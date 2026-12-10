"""AERO dashboard: the serving layer, the stream, the historical analysis and the two models.

Folders are given by environment variables:
  AERO_SERVING    output of serving.local_serving
  AERO_ANALYTICS  output of analytics.run_local
  AERO_ANOMALY    output of ml.anomaly_days
  AERO_MODEL      output of ml.delay_prediction, with the exported model in portable/
  AERO_STREAM     output of streaming.window_stats, and of ml.score_stream in predictions/
  AERO_CASSANDRA  host:port of the Cassandra that streaming.window_stats --cassandra writes to (optional)
  AERO_KIBANA_URL address of the Kibana that shows the same stream (optional)

Run: streamlit run dashboard/app.py
"""

import datetime as dt
import json
import os
import socket
import sys
import time

import altair as alt
import pandas as pd
import streamlit as st

# ml/portable.py is next to dashboard/ in the repository, and next to app.py in the image
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from ml.portable import load as load_portable  # noqa: E402

SERVING = os.environ.get("AERO_SERVING", "output/serving")
ANALYTICS = os.environ.get("AERO_ANALYTICS", "analytics/output")
ANOMALY = os.environ.get("AERO_ANOMALY", "ml/output/anomaly")
MODEL = os.environ.get("AERO_MODEL", "ml/output/delay_model")
STREAM = os.environ.get("AERO_STREAM", "output/stream")
CASSANDRA = os.environ.get("AERO_CASSANDRA")
KIBANA = os.environ.get("AERO_KIBANA_URL")

# Colour-vision-safe categorical order; a series keeps its colour everywhere
BLUE, ORANGE, AQUA, YELLOW, MAGENTA = "#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac"
LAYERS = alt.Scale(domain=["batch", "speed"], range=[BLUE, ORANGE])
CAUSES = {
    "carrier_delay_minutes": "Carrier",
    "weather_delay_minutes": "Weather",
    "nas_delay_minutes": "National Air System",
    "security_delay_minutes": "Security",
    "late_aircraft_delay_minutes": "Late aircraft",
}
# Below this many flights a day's rate says more about the sample than about the day
MIN_SAMPLE = 30
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def csv(folder, name):
    path = os.path.join(folder, name)
    return pd.read_csv(path) if os.path.exists(path) else None


def view(name):
    path = os.path.join(SERVING, name)
    try:
        return pd.read_parquet(path)
    except (FileNotFoundError, OSError):
        return None


def bars(data, x, y, title, y_title, x_sort=None, color=BLUE):
    return (
        alt.Chart(data, title=title)
        .mark_bar(color=color, cornerRadiusEnd=3)
        .encode(
            x=alt.X(f"{x}:O", title=None, sort=x_sort),
            y=alt.Y(f"{y}:Q", title=y_title),
            tooltip=[alt.Tooltip(f"{x}:O"), alt.Tooltip(f"{y}:Q", format=",.2f", title=y_title)],
        )
        .properties(height=260)
    )


def line(data, x, y, title, y_title, color=BLUE):
    return (
        alt.Chart(data, title=title)
        .mark_line(color=color, strokeWidth=2, point=alt.OverlayMarkDef(color=color))
        .encode(
            x=alt.X(f"{x}:O", title=None),
            y=alt.Y(f"{y}:Q", title=y_title),
            tooltip=[alt.Tooltip(f"{x}:O"), alt.Tooltip(f"{y}:Q", format=",.2f", title=y_title)],
        )
        .properties(height=260)
    )


def show(left, right):
    a, b = st.columns(2)
    card(a, left)
    card(b, right)


def chart_card(chart, **_):
    card(st, chart)


def table_card(data, **options):
    with st.container(border=True):
        st.dataframe(data, **options)


def section(title):
    st.markdown(f'<div class="section">{title}</div>', unsafe_allow_html=True)


def layer_comparison(live):
    """The speed layer's rates next to what the batch layer says is usual for the same routes."""
    section("Speed layer against the batch layer, by airport or airline")
    by = st.radio("Compare by", ["Airport", "Airline"], horizontal=True, key="compare_by")
    key = {"Airport": "origin", "Airline": "airline_iata"}[by]
    # Only flights on routes with a batch history, so both layers describe the same flights
    known = live[live["route_flights"].notna()].assign(
        delayed=lambda t: (t["departure_delay_minutes"] >= 15).astype(int),
        cancelled=lambda t: (t["flight_status"] == "cancelled").astype(int),
    )
    departed = known[known["departed"] == 1]
    measures = (
        (departed, "delayed", "route_dep_delay15_rate", "Departed 15+ min late (%)", "departures"),
        (known, "cancelled", "route_cancel_rate", "Cancelled (%)", "flights"),
    )
    charts = []
    for flights, observed, usual, title, counted in measures:
        grouped = flights.groupby(key).agg(n=(observed, "size"), speed=(observed, "mean"), batch=(usual, "mean"))
        grouped = grouped[grouped["n"] >= MIN_SAMPLE].nlargest(12, "n").reset_index()
        if grouped.empty:
            continue
        long = grouped.melt([key, "n"], ["speed", "batch"], "layer", "rate")
        long["percent"] = 100 * long["rate"]
        charts.append(
            alt.Chart(long, title=title)
            .mark_bar(cornerRadiusEnd=3)
            .encode(
                y=alt.Y(f"{key}:N", sort=list(grouped[key]), title=None, axis=alt.Axis(labelOverlap=False)),
                yOffset=alt.YOffset("layer:N", sort=["speed", "batch"]),
                x=alt.X("percent:Q", title="%"),
                color=alt.Color("layer:N", scale=LAYERS, title="Layer"),
                tooltip=[f"{key}:N", "layer:N", alt.Tooltip("percent:Q", format=".1f"),
                         alt.Tooltip("n:Q", title=counted)],
            )
            .properties(height=max(160, 34 * len(grouped)))
        )
    if not charts:
        st.caption(f"Not enough flights per {by.lower()} yet: a rate is shown from {MIN_SAMPLE} flights on.")
        return
    st.caption(
        f"Orange: what the speed layer saw, over all its days. Blue: the usual rate of the same routes in the batch "
        f"layer's last three years, averaged over the same flights. Only {by.lower()}s with {MIN_SAMPLE}+ flights."
    )
    if len(charts) == 2:
        show(*charts)
    else:
        chart_card(charts[0], use_container_width=True)


@st.fragment(run_every="30s")
def live_tab():
    batch = view("batch_daily")
    serving = view("serving_daily")
    live = view("serving_live_flights")
    if batch is None:
        st.info("No serving layer yet. Run serving.local_serving first.")
        return
    watermark = pd.to_datetime(batch["flight_date"]).max()
    st.caption(f"Batch layer covers flights through **{watermark:%d %b %Y}**. Later days come from the speed layer.")

    if live is None or live.empty:
        st.info("The speed layer has no US domestic flights yet.")
    else:
        live["flight_date"] = pd.to_datetime(live["flight_date"])
        day = st.selectbox("Flight date", sorted(live["flight_date"].dt.date.unique(), reverse=True))
        today = live[live["flight_date"].dt.date == day]
        departed = today[today["departed"] == 1]
        a, b, c, d = st.columns(4)
        a.metric("Flights seen by the API", f"{len(today):,}")
        b.metric("Departed", f"{len(departed):,}")
        c.metric(
            "Departed 15+ min late",
            f"{100 * (departed['departure_delay_minutes'] >= 15).mean():.1f}%" if len(departed) else "n/a",
        )
        d.metric("Cancelled", f"{(today['flight_status'] == 'cancelled').sum():,}")
        st.caption(
            "The API returns a sample of flights, so read these as rates of the sample, not national totals. "
            "A flight that is still scheduled can already carry a reported delay."
        )

        table = today.sort_values("departure_delay_minutes", ascending=False, na_position="last")[
            ["flight_iata", "origin", "dest", "flight_status", "scheduled_departure", "departure_delay_minutes",
             "route_avg_dep_delay_minutes", "route_dep_delay15_rate", "route_flights"]
        ].copy()
        table["route_dep_delay15_rate"] *= 100
        table["scheduled_departure"] = table["scheduled_departure"].str.slice(0, 16).str.replace("T", " ")
        table_card(
            table,
            hide_index=True,
            use_container_width=True,
            column_config={
                "flight_iata": "Flight",
                "origin": "From",
                "dest": "To",
                "flight_status": "Status",
                "scheduled_departure": "Scheduled departure (as reported)",
                "departure_delay_minutes": st.column_config.NumberColumn("Reported departure delay (min)", format="%d"),
                "route_avg_dep_delay_minutes": st.column_config.NumberColumn("Route average (min)", format="%.1f"),
                "route_dep_delay15_rate": st.column_config.NumberColumn("Route delayed 15+ (%)", format="%.1f"),
                "route_flights": st.column_config.NumberColumn("Route flights, 3 years", format="%d"),
            },
        )
        layer_comparison(live)

    if serving is not None:
        serving["flight_date"] = pd.to_datetime(serving["flight_date"])
        recent = serving[serving["flight_date"] > watermark - pd.Timedelta(days=90)].copy()
        recent["Departed 15+ min late (%)"] = (100 * recent["dep_delayed15"] / recent["departures"]).where(
            recent["departures"] >= MIN_SAMPLE
        )
        recent["Cancelled (%)"] = (100 * recent["cancelled"] / recent["flights"]).where(recent["flights"] >= MIN_SAMPLE)
        section("Unified view: last 90 batch days, then the speed layer")
        st.caption(
            f"A gap between the layers means BTS has not published those months and the speed layer was not running. "
            f"A rate is drawn only for days with at least {MIN_SAMPLE} flights behind it."
        )
        # one date range for both charts, so a layer without a point on one of them still keeps its place
        first, last = recent["flight_date"].min(), recent["flight_date"].max() + pd.Timedelta(days=1)
        span = [alt.DateTime(year=d.year, month=d.month, date=d.day) for d in (first, last)]
        for column, base in (("Departed 15+ min late (%)", "departures"), ("Cancelled (%)", "flights")):
            chart_card(
                alt.Chart(recent.dropna(subset=[column]), title=column)
                .mark_circle(size=45)
                .encode(
                    x=alt.X("flight_date:T", title=None, scale=alt.Scale(domain=span)),
                    y=alt.Y(f"{column}:Q", title="%"),
                    color=alt.Color("layer:N", scale=LAYERS, title="Layer"),
                    tooltip=["flight_date:T", "layer:N", f"{base}:Q", alt.Tooltip(f"{column}:Q", format=".1f")],
                )
                .properties(height=220),
                use_container_width=True,
            )


def stream_frame(name):
    try:
        return pd.read_parquet(os.path.join(STREAM, name))
    except (FileNotFoundError, OSError, ValueError):
        return None


def json_lines(name):
    path = os.path.join(STREAM, name)
    if not os.path.exists(path):
        return []
    rows = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:  # the last line may still be being written
                pass
    return rows


def json_file(name):
    try:
        with open(os.path.join(STREAM, name), encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, OSError, json.JSONDecodeError):
        return None


def progress_frame():
    rows = json_lines("progress.jsonl")
    return pd.DataFrame(rows) if rows else None


# The steps of k8s/stream-demo.sh, under the names it writes to status.jsonl
STEPS = {
    "topic": "Prepare Kafka topic",
    "replay": "Replay flights",
    "stream": "Compute windows",
    "score": "Score delays",  # only in a run with SCORE=1
    "verify": "Check against batch",
}


def stream_position(replayed, progress):
    """How far the Spark job has read: (share of the messages, what to say about it)."""
    total = replayed["messages"] + 1 if replayed else 0  # and the end marker
    read = 0
    if progress is not None:
        read = int(progress.groupby("query")["input_rows"].sum().reindex(
            ["airport_windows", "airline_windows"], fill_value=0).min())
    if not read:
        return 0.0, "Starting the Spark driver and executors"
    if not total:
        return 0.0, f"Spark has read {read:,} messages"
    if read < total:
        return read / total, f"Spark has read {read:,} of {total:,} messages"
    return 1.0, "All messages read. Closing the last windows"


def run_status(progress):
    """Where a run of k8s/stream-demo.sh stands. Returns False if there is no run to report."""
    events = json_lines("status.jsonl")
    if not events:
        return False
    started = {e["stage"]: e["time"] for e in events}
    current = [e["stage"] for e in events if e["stage"] in (*STEPS, "done", "failed")][-1]
    now = int(time.time())
    names = [s for s in STEPS if s != "score" or s in started]
    for i, (column, key) in enumerate(zip(st.columns(len(names)), names)):
        end = next((started[s] for s in names[i + 1:] + ["done"] if s in started), None)
        if key not in started:
            mark, note = "⚪", "waiting"
        elif end:
            mark, note = "✅", f"{end - started[key]} s"
        elif current == "failed":
            mark, note = "❌", "stopped"
        else:
            mark, note = "⏳", f"{max(now - started[key], 0)} s so far"
        column.markdown(f"{mark} **{STEPS[key]}**  \n{note}")

    replayed = json_file("replay.json")
    if current == "topic":
        st.progress(0.0, "Creating an empty topic")
    elif current == "replay":
        if replayed and replayed["sent"]:
            st.progress(
                replayed["sent"] / replayed["messages"],
                f"{replayed['sent']:,} of {replayed['messages']:,} messages sent to Kafka "
                f"({replayed['flights']:,} real flights, some sent twice)",
            )
        else:
            st.progress(0.0, "Reading the flights from the history")
    elif current == "stream":
        st.progress(*stream_position(replayed, progress))
    elif current == "verify":
        st.progress(1.0, "Computing the same windows in one batch job, to compare them one by one")
    elif current == "failed":
        st.error("The run stopped before it finished. The terminal shows why.")
    elif current == "done":
        checked = json_file("verification.json")
        took = started["done"] - events[0]["time"]
        if checked:
            airline = checked["airline_windows"]
            different = checked["windows_that_differ"] + airline["windows_that_differ"]
            (st.success if different == 0 else st.error)(
                f"Run finished in {took} s. Compared with batch: {checked['windows_that_differ']:,} of "
                f"{checked['windows']:,} airport windows and {airline['windows_that_differ']:,} of "
                f"{airline['windows']:,} airline windows differ."
            )
        else:
            st.success(f"Run finished in {took} s.")
    tests = []
    if "broker_killed" in started:
        tests.append(
            f"A Kafka broker was killed on purpose {started['broker_killed'] - events[0]['time']} s "
            "into the run. The other two keep copies of its partitions and take over."
        )
    if "executor_deleted" in started:
        tests.append(
            f"An executor was deleted on purpose {started['executor_deleted'] - events[0]['time']} s "
            "into the run. Spark replaces it and the job goes on."
        )
    if tests:
        st.info("**Fault tolerance test** (planned, not an error)\n\n" + "\n".join(f"- {t}" for t in tests))
    return True


@st.cache_resource
def cassandra_session(address):
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
    from cassandra.policies import WhiteListRoundRobinPolicy

    host, port = address.rsplit(":", 1)
    # Only the address given here is reachable; the node's own address is inside the cluster
    only = ExecutionProfile(load_balancing_policy=WhiteListRoundRobinPolicy([socket.gethostbyname(host)]))
    cluster = Cluster([host], port=int(port), execution_profiles={EXEC_PROFILE_DEFAULT: only}, connect_timeout=5)
    return cluster.connect("aero")


def served_windows(airport):
    """The latest windows of one airport, read from its partition in the serving store."""
    section("Serving store")
    try:
        session = cassandra_session(CASSANDRA)
        started = time.monotonic()
        rows = list(session.execute(
            "SELECT window_start, flights, cancelled, delayed15, delay15_rate, cancel_rate "
            "FROM airport_windows WHERE origin = %s LIMIT 12", (airport,),
        ))
        took = 1000 * (time.monotonic() - started)
    except Exception as e:  # the rest of the tab does not depend on Cassandra
        st.caption(f"Cassandra at {CASSANDRA} did not answer: {type(e).__name__}")
        return
    st.caption(
        f"The latest {len(rows)} windows of {airport}, newest first, read from one partition of "
        f"Cassandra in {took:.0f} ms"
    )
    if rows:
        frame = pd.DataFrame(rows)
        for column in ("delay15_rate", "cancel_rate"):
            frame[column] = (100 * frame[column]).round(1)
        table_card(frame, hide_index=True, use_container_width=True)


@st.fragment(run_every="3s")
def airline_delays():
    windows = stream_frame("airline_windows")
    if windows is None:
        return
    # The windows overlap, so a flight is in three of them; that leaves each airline's rate as it is
    totals = windows[windows["airline"] != "ZZZ"].groupby("airline")[["departures", "delayed15"]].sum()
    busiest = totals[totals["departures"] > 0].nlargest(15, "departures")
    data = busiest.assign(percent=100 * busiest["delayed15"] / busiest["departures"]).reset_index()
    section("Airlines in the stream")
    chart_card(
        alt.Chart(data, title="Departed 15+ min late, 15 busiest airlines (%)")
        .mark_bar(color=BLUE, cornerRadiusEnd=3)
        .encode(
            x=alt.X("percent:Q", title="%"),
            y=alt.Y("airline:N", sort="-x", title=None),
            tooltip=["airline:N", alt.Tooltip("percent:Q", format=".1f")],
        )
        .properties(height=340),
        use_container_width=True,
    )


def stream_tab():
    progress = progress_frame()
    running = run_status(progress)
    windows = stream_frame("airport_windows")
    if windows is None or progress is None:
        if running:
            st.caption("The charts appear when the first windows close.")
        else:
            st.info("No streaming results yet. Replay flights and run streaming.window_stats first.")
        return
    windows = windows[windows["origin"] != "ZZZ"].copy()
    windows["window_start"] = pd.to_datetime(windows["window_start"], utc=True).dt.tz_localize(None)
    batches = progress[(progress["query"] == "airport_windows") & (progress["input_rows"] > 0)]
    a, b, c, d = st.columns(4)
    a.metric("Messages read", f"{batches['input_rows'].sum():,}")
    b.metric("Departures in closed windows", f"{windows['flights'].sum():,}")
    c.metric("Dropped as too late", f"{progress.loc[progress['query'] == 'airport_windows', 'dropped_late'].sum():,}")
    d.metric("Repeated messages removed", f"{progress.loc[progress['query'] == 'airport_windows', 'dropped_duplicates'].sum():,}")
    st.caption("One-hour windows by the departure airport's local clock. A window appears once the watermark passes its end.")

    busiest = windows.groupby("origin")["flights"].sum().sort_values(ascending=False).head(30).index.tolist()
    # The list changes while a run goes on; keep the airport that was picked
    picked = st.session_state.get("picked_airport")
    airport = st.selectbox("Airport", busiest, index=busiest.index(picked) if picked in busiest else 0)
    st.session_state["picked_airport"] = airport
    chosen = windows[windows["origin"] == airport].sort_values("window_start")
    volume = chosen.rename(columns={"departures": "Departed", "cancelled": "Cancelled"}).melt(
        id_vars="window_start", value_vars=["Departed", "Cancelled"], var_name="outcome", value_name="count")
    chart_card(
        alt.Chart(volume, title=f"{airport}: flights per hour")
        .mark_bar()
        .encode(
            x=alt.X("window_start:T", title=None),
            y=alt.Y("count:Q", title="Flights", stack="zero"),
            color=alt.Color("outcome:N", title=None, scale=alt.Scale(domain=["Departed", "Cancelled"], range=[BLUE, ORANGE])),
            tooltip=["window_start:T", "outcome:N", "count:Q"],
        )
        .properties(height=220),
        use_container_width=True,
    )
    for column, title in (("delay15_rate", "Departed 15+ min late (%)"), ("cancel_rate", "Cancelled (%)")):
        data = chosen.assign(percent=100 * chosen[column])
        chart_card(
            alt.Chart(data, title=f"{airport}: {title}")
            .mark_line(color=BLUE, point=True)
            .encode(
                x=alt.X("window_start:T", title=None),
                y=alt.Y("percent:Q", title="%"),
                tooltip=["window_start:T", "flights:Q", alt.Tooltip("percent:Q", format=".1f")],
            )
            .properties(height=220),
            use_container_width=True,
        )

    if CASSANDRA:
        served_windows(airport)

    found = stream_frame("alerts")
    section("Alerts: airport hours far above the airport's usual level")
    if found is None:
        st.caption("No alerts. They need the job to be started with --baseline.")
    else:
        found = found[found["origin"] != "ZZZ"].copy()
        found["window_start"] = pd.to_datetime(found["window_start"], utc=True).dt.tz_localize(None)
        for column in ("delay15_rate", "usual_delay15_rate", "cancel_rate", "usual_cancel_rate"):
            found[column] *= 100
        table_card(
            found.sort_values(["window_start", "flights"], ascending=False)[
                ["window_start", "origin", "flights", "delay15_rate", "usual_delay15_rate", "cancel_rate", "usual_cancel_rate"]
            ],
            hide_index=True,
            use_container_width=True,
            column_config={
                "window_start": st.column_config.DatetimeColumn("Hour from", format="YYYY-MM-DD HH:mm"),
                "origin": "Airport",
                "flights": "Flights",
                "delay15_rate": st.column_config.NumberColumn("Delayed 15+ (%)", format="%.0f"),
                "usual_delay15_rate": st.column_config.NumberColumn("Usually (%)", format="%.0f"),
                "cancel_rate": st.column_config.NumberColumn("Cancelled (%)", format="%.0f"),
                "usual_cancel_rate": st.column_config.NumberColumn("Usually (%)", format="%.1f"),
            },
        )

    airline_delays()

    section("Micro-batches")
    shown = batches.assign(number=range(1, len(batches) + 1))
    show(
        line(shown, "number", "rows_per_second", "Rows processed per second", "Rows/s"),
        line(shown, "number", "state_rows", "Rows held in state", "Rows"),
    )


def history_tab():
    years = csv(ANALYTICS, "delays_by_year.csv")
    if years is None:
        st.info("No analysis results yet. Run analytics.run_local first.")
        return
    low, high = int(years["Year"].min()), int(years["Year"].max())
    start, end = st.slider("Years (applies to the tiles and the yearly charts)", low, high, (low, high))
    y = years[years["Year"].between(start, end)].copy()
    total, cancelled = y["total_flights"].sum(), y["cancelled_flights"].sum()
    departures = y["delayed_flights_15min"] / (y["delay_rate_15min"] / 100)
    a, b, c, d = st.columns(4)
    a.metric("Scheduled flights", f"{total / 1e6:,.1f} million")
    b.metric("Departed 15+ min late", f"{100 * y['delayed_flights_15min'].sum() / departures.sum():.2f}%")
    c.metric("Cancelled", f"{100 * cancelled / total:.2f}%")
    d.metric("Average departure delay", f"{(y['avg_departure_delay'] * departures).sum() / departures.sum():.1f} min")

    if start == 1987:
        st.caption("1987 holds October to December only.")
    y["flights_million"] = y["total_flights"] / 1e6
    show(
        bars(y, "Year", "flights_million", "Scheduled flights per year", "Million"),
        line(y, "Year", "avg_departure_delay", "Average departure delay", "Minutes", YELLOW),
    )
    show(
        line(y, "Year", "delay_rate_15min", "Departures delayed 15+ minutes", "%", ORANGE),
        line(y, "Year", "cancellation_rate", "Cancellation rate", "%", MAGENTA),
    )

    causes = y[y["Year"] >= 2004].melt("Year", list(CAUSES), "cause", "minutes")
    if not causes.empty:
        causes["cause"] = causes["cause"].map(CAUSES)
        chart_card(
            alt.Chart(causes, title="Delay minutes by cause, flights arriving 15+ minutes late (2004 on)")
            .mark_bar(stroke="white", strokeWidth=1)
            .encode(
                x=alt.X("Year:O", title=None),
                y=alt.Y("minutes:Q", stack="normalize", title="Share"),
                color=alt.Color(
                    "cause:N", title="Cause",
                    scale=alt.Scale(domain=list(CAUSES.values()), range=[BLUE, ORANGE, AQUA, YELLOW, MAGENTA]),
                ),
                tooltip=["Year:O", "cause:N", alt.Tooltip("minutes:Q", format=",.0f")],
            )
            .properties(height=250),
            use_container_width=True,
        )

    section("Cycles, all years")
    cycle = st.radio("Group by", ["Month", "Day of week", "Departure hour"], horizontal=True)
    name, key = {"Month": ("monthly_trends.csv", "Month"), "Day of week": ("day_of_week.csv", "day_name"),
                 "Departure hour": ("departure_hour.csv", "departure_hour")}[cycle]
    data = csv(ANALYTICS, name)
    order = None
    if cycle == "Month":
        data["Month"] = [MONTHS[int(m) - 1] for m in data["Month"]]
        order = MONTHS
    elif cycle == "Day of week":
        order = list(data["day_name"])
    show(
        bars(data, key, "delay_rate_15min", "Departures delayed 15+ minutes", "%", order, ORANGE),
        bars(data, key, "cancellation_rate", "Cancellation rate", "%", order, MAGENTA),
    )

    section("Largest airlines and busiest routes, all years")
    for name, key, label in (("top_airlines.csv", "Reporting_Airline", "Airline code"), ("top_routes.csv", "route", "Route")):
        data = csv(ANALYTICS, name)
        table_card(
            data[[key, "total_flights", "delay_rate_15min", "cancellation_rate", "avg_departure_delay"]],
            hide_index=True,
            use_container_width=True,
            column_config={
                key: label,
                "total_flights": st.column_config.NumberColumn("Flights", format="%d"),
                "delay_rate_15min": st.column_config.NumberColumn("Delayed 15+ (%)", format="%.1f"),
                "cancellation_rate": st.column_config.NumberColumn("Cancelled (%)", format="%.2f"),
                "avg_departure_delay": st.column_config.NumberColumn("Average delay (min)", format="%.1f"),
            },
        )


def anomaly_tab():
    daily = csv(ANOMALY, "daily_scores.csv")
    flagged = csv(ANOMALY, "anomaly_days.csv")
    events = csv(ANOMALY, "anomaly_events.csv")
    if daily is None or events is None:
        st.info("No anomaly results yet. Run ml.anomaly_days first.")
        return
    for frame in (daily, flagged):
        frame["flight_date"] = pd.to_datetime(frame["flight_date"])
        frame["Cancelled (%)"] = 100 * frame["cancel_rate"]
    low, high = daily["flight_date"].dt.year.min(), daily["flight_date"].dt.year.max()
    start, end = st.slider("Years", int(low), int(high), (int(low), int(high)), key="anomaly_years")
    d = daily[daily["flight_date"].dt.year.between(start, end)]
    f = flagged[flagged["flight_date"].dt.year.between(start, end)]
    base = alt.Chart(d).mark_line(color=BLUE, strokeWidth=1).encode(
        x=alt.X("flight_date:T", title=None), y=alt.Y("Cancelled (%):Q", title="% cancelled")
    )
    dots = alt.Chart(f).mark_circle(color=ORANGE, size=55, opacity=1).encode(
        x="flight_date:T",
        y="Cancelled (%):Q",
        tooltip=["flight_date:T", alt.Tooltip("Cancelled (%):Q", format=".1f"), alt.Tooltip("score:Q", format=".1f")],
    )
    st.caption("Blue: daily cancellation rate. Orange: days flagged as abnormal against their seasonal baseline.")
    chart_card((base + dots).properties(height=270), use_container_width=True)
    st.caption(
        "Reasons are the codes the airlines reported, available from June 2003. 'Known disruption' is matched "
        "against a short hand-made list (ml/reference_events.csv), so an empty cell does not mean nothing happened."
    )

    events["start"] = pd.to_datetime(events["start"])
    e = events[events["start"].dt.year.between(start, end)].copy()
    for column in ("peak_cancel_rate", "baseline_at_peak", "main_reason_share", "top_airline_share"):
        e[column] *= 100
    e["reference_event"] = e["reference_event"].fillna("")
    table_card(
        e[["start", "end", "reference_event", "excess_cancellations", "peak_cancel_rate", "baseline_at_peak",
           "main_reason", "top_airports", "top_airline", "top_airline_share"]],
        hide_index=True,
        use_container_width=True,
        column_config={
            "start": st.column_config.DateColumn("From"),
            "end": "To",
            "excess_cancellations": st.column_config.NumberColumn("Excess cancellations", format="%d"),
            "peak_cancel_rate": st.column_config.NumberColumn("Peak (%)", format="%.1f"),
            "baseline_at_peak": st.column_config.NumberColumn("Normal (%)", format="%.1f"),
            "main_reason": "Main recorded reason",
            "top_airports": "Hardest hit airports (cancel rate)",
            "top_airline": "Airline",
            "top_airline_share": st.column_config.NumberColumn("Share of cancellations (%)", format="%.0f"),
            "reference_event": "Known disruption",
        },
    )


@st.cache_resource
def portable_model(folder, changed):
    """The exported model; changed (when model.json was written) loads it again after a new training."""
    return load_portable(folder)


def flight_form():
    section("Predict one flight")
    folder = os.path.join(MODEL, "portable")
    spec = os.path.join(folder, "model.json")
    if not os.path.exists(spec):
        st.info("No exported model yet. ml.delay_prediction writes it to portable/ next to its results.")
        return
    model = portable_model(folder, os.path.getmtime(spec))
    airlines = sorted(key[0] for key in model.history["airline_rate"])
    origins = sorted({origin for origin, _ in model.routes})
    first, second, third, fourth = st.columns(4)
    airline = first.selectbox("Airline", airlines, index=airlines.index("DL") if "DL" in airlines else 0,
                              key="predict_airline")
    number = second.text_input("Flight number", "1", key="predict_number").strip()
    origin = third.selectbox("From", origins, index=origins.index("ATL") if "ATL" in origins else 0, key="predict_origin")
    destinations = sorted(dest for start, dest in model.routes if start == origin)
    dest = fourth.selectbox("To", destinations, key="predict_dest")
    first, second, third, _ = st.columns(4)
    day = first.date_input("Date", dt.date.today(), key="predict_date")
    leaves = second.time_input("Scheduled departure (local)", dt.time(8, 0), step=900, key="predict_departure")
    arrives = third.time_input("Scheduled arrival (local)", dt.time(10, 30), step=900, key="predict_arrival")

    result = model.predict(airline, number, origin, dest, day, leaves.hour * 100 + leaves.minute,
                           arrives.hour * 100 + arrives.minute)
    p, usual, inputs = result["probability"], model.spec["overall_rate"], result["inputs"]
    first, second, third = st.columns(3)
    first.metric("Chance of arriving 15+ min late", f"{100 * p:.1f}%",
                 f"{100 * (p - usual):+.1f} points against an average flight", delta_color="inverse")
    second.metric("Average flight", f"{100 * usual:.1f}%")
    third.metric("Flagged from", f"{100 * model.threshold:.0f}%")
    if result["delayed"]:
        st.warning(f"Flagged: at {100 * model.threshold:.0f}% or more the model expects this flight to be late.")
    else:
        st.success(f"Not flagged: below the {100 * model.threshold:.0f}% the model flags from.")

    hour, landing = leaves.hour, arrives.hour
    history = pd.DataFrame([
        (f"Route {origin} → {dest}", inputs["route_rate"]),
        (f"{airline}{number} on this route", inputs["flight_rate"]),
        (f"Airline {airline}", inputs["airline_rate"]),
        (f"{airline} at {origin}", inputs["airline_origin_rate"]),
        (f"Departures from {origin} at {hour}:00", inputs["origin_hour_rate"]),
        (f"Arrivals at {dest} at {landing}:00", inputs["dest_hour_rate"]),
        (f"Airport {origin}", inputs["origin_rate"]),
        (f"Airport {dest}", inputs["dest_rate"]),
    ], columns=["group", "percent"]).assign(percent=lambda t: 100 * t["percent"])
    schedule = pd.DataFrame([
        ("Distance (miles)", inputs["Distance"]),
        ("Scheduled gate to gate (min)", inputs["CRSElapsedTime"]),
        (f"Departures from {origin} in that hour, average day", inputs["origin_hour_departures"]),
        (f"Arrivals at {dest} in that hour, average day", inputs["dest_hour_arrivals"]),
    ], columns=["input", "value"])
    left, right = st.columns(2)
    with left:
        table_card(history, hide_index=True, use_container_width=True, column_config={
            "group": "Arrived 15+ min late in the past",
            "percent": st.column_config.NumberColumn("%", format="%.1f"),
        })
    with right:
        table_card(schedule, hide_index=True, use_container_width=True, column_config={
            "input": "From the schedule",
            "value": st.column_config.NumberColumn("Value", format="%.0f"),
        })
    low, high = model.spec.get("history_years", ["?", "?"])
    st.caption(
        f"{model.spec['model']}, version {model.spec.get('version', '?')}. History from {low} to {high}; "
        f"a group without history counts as an average flight ({100 * usual:.1f}%). Weather is not an input."
    )


def scored_frame():
    """Flights scored by ml.score_stream, the latest score of each."""
    scored = stream_frame("predictions")
    if scored is None or scored.empty:
        return None
    scored = scored[scored["origin"] != "ZZZ"].copy()
    scored["scheduled_departure"] = pd.to_datetime(scored["scheduled_departure"], utc=True).dt.tz_localize(None)
    # A flight sent twice may be scored in two micro-batches; keep its latest score
    return scored.sort_values("scored_at").drop_duplicates(["flight_date", "flight", "origin"], keep="last")


def outcome_check(scored):
    """Predictions against what happened, for the flights whose arrival is known."""
    known = scored[scored["arrival_delay_minutes"].notna()].copy()
    if len(known) < MIN_SAMPLE:
        return
    known["late"] = (known["arrival_delay_minutes"] >= 15).astype(int)
    flagged = known["predicted_delayed"] == 1
    section("Predictions against what happened")
    a, b, c = st.columns(3)
    a.metric("Arrived 15+ min late", f"{100 * known['late'].mean():.1f}%")
    b.metric("Late among flagged flights", f"{100 * known.loc[flagged, 'late'].mean():.1f}%" if flagged.any() else "n/a")
    c.metric("Late flights that were flagged",
             f"{100 * flagged[known['late'] == 1].mean():.1f}%" if known["late"].any() else "n/a")
    known["bin"] = (known["delay_probability"] * 10).clip(upper=9).astype(int)
    bins = known.groupby("bin").agg(flights=("late", "size"), predicted=("delay_probability", "mean"), observed=("late", "mean"))
    bins = bins[bins["flights"] >= MIN_SAMPLE].assign(predicted=lambda t: 100 * t["predicted"],
                                                      observed=lambda t: 100 * t["observed"])
    if len(bins) >= 2:
        top = float(bins[["predicted", "observed"]].max().max())
        diagonal = alt.Chart(pd.DataFrame({"x": [0, top], "y": [0, top]})).mark_line(color="#c2c2c2").encode(x="x:Q", y="y:Q")
        points = alt.Chart(bins.reset_index()).mark_line(color=ORANGE, point=True).encode(
            x=alt.X("predicted:Q", title="Predicted delay probability (%)"),
            y=alt.Y("observed:Q", title="Arrived 15+ min late (%)"),
            tooltip=[alt.Tooltip("predicted:Q", format=".1f"), alt.Tooltip("observed:Q", format=".1f"), "flights:Q"],
        )
        chart_card((diagonal + points).properties(height=250, title="Scored flights by predicted probability (grey: perfect)"),
                   use_container_width=True)
    st.caption(f"{len(known):,} scored flights whose arrival delay is known; cancelled and diverted flights have none.")


@st.fragment(run_every="10s")
def scored_flights():
    section("Flights in the stream, scored as they arrive")
    scored = scored_frame()
    if scored is None:
        st.info("No scored flights yet. Run ml.score_stream on the replayed flights.")
        return
    a, b, c = st.columns(3)
    a.metric("Flights scored", f"{len(scored):,}")
    b.metric("Flagged as likely late", f"{100 * scored['predicted_delayed'].mean():.1f}%")
    c.metric("Average predicted probability", f"{100 * scored['delay_probability'].mean():.1f}%")
    busiest = scored["origin"].value_counts().head(30).index.tolist()
    airport = st.selectbox("Departure airport", ["All airports"] + busiest, key="scored_airport")
    shown = scored if airport == "All airports" else scored[scored["origin"] == airport]
    # 20 bins of 5 points each; a probability of 1 goes into the last one
    counts = (shown["delay_probability"] * 20).astype(int).clip(upper=19).value_counts()
    histogram = pd.DataFrame({"from": counts.index * 5, "to": counts.index * 5 + 5, "flights": counts.values})
    chart_card(
        alt.Chart(histogram, title=f"{airport}: flights by predicted probability")
        .mark_bar(color=BLUE)
        .encode(
            x=alt.X("from:Q", bin="binned", title="Chance of 15+ min late (%)"),
            x2="to:Q",
            y=alt.Y("flights:Q", title="Flights"),
            tooltip=["from:Q", "to:Q", "flights:Q"],
        )
        .properties(height=220),
        use_container_width=True,
    )
    shown = shown.sort_values("delay_probability", ascending=False).head(200).assign(
        percent=lambda t: 100 * t["delay_probability"], flagged=lambda t: t["predicted_delayed"] == 1)
    table_card(
        shown[["scheduled_departure", "flight", "origin", "dest", "percent", "flagged", "arrival_delay_minutes"]],
        hide_index=True,
        use_container_width=True,
        column_config={
            "scheduled_departure": st.column_config.DatetimeColumn("Scheduled departure", format="YYYY-MM-DD HH:mm"),
            "flight": "Flight",
            "origin": "From",
            "dest": "To",
            "percent": st.column_config.ProgressColumn("Chance of 15+ min late (%)", format="%.0f", min_value=0, max_value=100),
            "flagged": st.column_config.CheckboxColumn("Flagged"),
            "arrival_delay_minutes": st.column_config.NumberColumn("Arrival delay (min)", format="%d"),
        },
    )
    latest = scored.iloc[-1]
    st.caption(f"The 200 riskiest flights shown. Scored with {latest['model']}, version {latest['model_version']}.")
    outcome_check(scored)


def model_tab():
    model_results()
    flight_form()
    scored_flights()


def model_results():
    metrics = csv(MODEL, "metrics.csv")
    if metrics is None:
        st.info("No model results yet. Run ml.delay_prediction first.")
        return
    with open(os.path.join(MODEL, "run_info.json"), encoding="utf-8") as f:
        info = json.load(f)
    years = " and ".join(str(year) for year in info["train_years"])
    st.caption(
        f"Predicts arrival 15+ minutes late from the schedule and earlier years. Trained on "
        f"{info['train_rows']:,} flights of {years}, chosen on {info['validation_year']}, "
        f"tested on {info['test_year']}. Weather is not an input."
    )
    test = metrics[metrics["split"].str.startswith("test")].copy()
    scores = test.set_index("model")
    best, simple = scores.loc[info["best_model"]], scores.loc["History of airport and hour only"]
    flagged = csv(MODEL, "thresholds_test.csv")
    flagged = flagged[(flagged["threshold"] - info["threshold"]).abs() < 1e-9].iloc[0]
    a, b, c, d = st.columns(4)
    a.metric(f"ROC AUC, {info['best_model'].lower()}", f"{best['roc_auc']:.3f}")
    b.metric("ROC AUC, airport and hour history", f"{simple['roc_auc']:.3f}")
    c.metric("Delayed among the riskiest 10%", f"{100 * best['top10pct_delay_rate']:.1f}%")
    d.metric("Delayed among all flights", f"{100 * best['delay_rate']:.1f}%")
    st.caption(
        f"The schedule alone does not predict delays well. Flagging flights at probability {info['threshold']:.2f} "
        f"or more marks {100 * flagged['flagged_share']:.0f}% of them, finds {100 * flagged['recall']:.0f}% of the "
        f"delays and is right {100 * flagged['precision']:.0f}% of the time."
    )

    test["top10pct_delay_rate"] *= 100
    table_card(
        test[["model", "roc_auc", "pr_auc", "brier", "log_loss", "top10pct_delay_rate", "top10pct_lift"]],
        hide_index=True,
        use_container_width=True,
        column_config={
            "model": f"Model, tested on {info['test_year']}",
            "roc_auc": st.column_config.NumberColumn("ROC AUC", format="%.3f"),
            "pr_auc": st.column_config.NumberColumn("PR AUC", format="%.3f"),
            "brier": st.column_config.NumberColumn("Brier (lower is better)", format="%.4f"),
            "log_loss": st.column_config.NumberColumn("Log loss (lower is better)", format="%.4f"),
            "top10pct_delay_rate": st.column_config.NumberColumn("Delayed in riskiest 10% (%)", format="%.1f"),
            "top10pct_lift": st.column_config.NumberColumn("Lift", format="%.2f"),
        },
    )
    calibration = csv(MODEL, "calibration_test.csv")
    calibration["predicted"] *= 100
    calibration["observed"] *= 100
    calibration = calibration[calibration["flights"] >= 500]
    top = float(calibration[["predicted", "observed"]].max().max())
    diagonal = alt.Chart(pd.DataFrame({"x": [0, top], "y": [0, top]})).mark_line(color="#c2c2c2").encode(x="x:Q", y="y:Q")
    points = alt.Chart(calibration).mark_line(color=BLUE, point=True).encode(
        x=alt.X("predicted:Q", title="Predicted delay probability (%)"),
        y=alt.Y("observed:Q", title="Observed delay rate (%)"),
        tooltip=[alt.Tooltip("predicted:Q", format=".1f"), alt.Tooltip("observed:Q", format=".1f"), "flights:Q"],
    )
    importance = csv(MODEL, "feature_importance.csv").head(10)
    features = (
        alt.Chart(importance, title="Most used inputs of the gradient boosted trees")
        .mark_bar(color=BLUE, cornerRadiusEnd=3)
        .encode(x=alt.X("importance:Q", title="Importance"), y=alt.Y("feature:N", sort="-x", title=None),
                tooltip=["feature:N", alt.Tooltip("importance:Q", format=".3f")])
        .properties(height=270)
    )
    title = f"Calibration of {info['best_model'].lower()} on {info['test_year']} (grey: perfect)"
    show((diagonal + points).properties(height=270, title=title), features)
    st.caption("Where the blue line falls below the grey one, the model overstates the risk. Do not read high probabilities literally.")


STYLE = """
<style>
.section {font-size: 1.05rem; font-weight: 700; margin: 14px 0 2px; padding-left: 10px; border-left: 4px solid #257de0;}
.stApp {background: #f5f7fb;}
header[data-testid="stHeader"], #MainMenu, footer, .stDeployButton {display: none;}
.block-container {padding: .8rem 1.5rem 2rem; max-width: 1680px;}
.stTabs [data-baseweb="tab-list"] {gap: 4px; border-bottom: 1px solid #e3e8f0;}
.stTabs [data-baseweb="tab"] {padding: 6px 18px; border-radius: 8px 8px 0 0;}
.stTabs [aria-selected="true"] {background: #e8f0fe;}
div[data-testid="stMetric"], .kpi {background: #ffffff; border: 1px solid #e3e8f0; border-radius: 10px; padding: 10px 16px;}
div[data-testid="stVerticalBlockBorderWrapper"]:has(> div > div[data-testid="stVerticalBlock"]
    > div[data-testid="stElementContainer"] div[data-testid="stVegaLiteChart"]),
div[data-testid="stVerticalBlockBorderWrapper"]:has(> div > div[data-testid="stVerticalBlock"]
    > div[data-testid="stElementContainer"] div[data-testid="stDataFrame"]) {
    background: #ffffff; border-color: #e3e8f0; border-radius: 10px;}
.top {display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px;}
.brand {font-size: 1.35rem; font-weight: 700; letter-spacing: .3px;}
.brand span {color: #64748b; font-weight: 400; font-size: .95rem; margin-left: 10px;}
a.pill {text-decoration: none; color: #257de0;}
.pill {border: 1px solid #e3e8f0; background: #ffffff; border-radius: 20px; padding: 4px 12px; font-size: .78rem; color: #475569;
    margin-left: 8px;}
.kpi .label {color: #64748b; font-size: .74rem; text-transform: uppercase; letter-spacing: .8px;}
.kpi .value {font-size: 1.9rem; font-weight: 700; line-height: 1.25;}
.kpi .foot {display: flex; justify-content: space-between; align-items: flex-end; font-size: .78rem; color: #64748b;
    white-space: nowrap; gap: 8px; overflow: hidden;}
.kpi .foot svg {flex: 0 1 112px; min-width: 0;}
.good {color: #0f9d6b;} .bad {color: #d93a3a;}
.status {text-align: right; color: #64748b; font-size: .85rem; padding-top: 1.9rem;}
div[data-testid="stMetricValue"] {font-size: 1.8rem;}
div[data-testid="stMetricLabel"] * {white-space: normal;}
@media (max-width: 1700px) {html {font-size: 14px;}}
</style>
"""


def card(column, chart):
    with column.container(border=True):
        st.altair_chart(chart, use_container_width=True)


def spark(values, color):
    """A small trend line drawn inside a KPI card."""
    low, high = min(values), max(values)
    step = 110 / max(len(values) - 1, 1)
    points = " ".join(f"{i * step:.1f},{28 - 26 * (v - low) / ((high - low) or 1):.1f}" for i, v in enumerate(values))
    return ('<svg width="112" height="30" viewBox="0 0 112 30" preserveAspectRatio="none">'
            f'<polyline fill="none" stroke="{color}" stroke-width="1.8" points="{points}"/></svg>')


def kpi(column, label, value, change, higher_is_good, against, trend, color):
    note = ""
    if change is not None:
        good = (change >= 0) == higher_is_good
        note = f'<span class="{"good" if good else "bad"}">{"▲" if change >= 0 else "▼"} {abs(change):.1f}%</span> {against}'
    column.markdown(
        f'<div class="kpi"><div class="label">{label}</div><div class="value">{value}</div>'
        f'<div class="foot"><div>{note}</div>{spark(trend, color)}</div></div>',
        unsafe_allow_html=True,
    )


def totals(days):
    departures = days["departures"].sum()
    return {
        "flights": days["flights"].sum(),
        "delayed": 100 * days["dep_delayed15"].sum() / departures,
        "cancelled": 100 * days["cancelled"].sum() / days["flights"].sum(),
        "minutes": (days["avg_dep_delay_minutes"] * days["departures"]).sum() / departures,
    }


def rates(days, key):
    grouped = days.groupby(key, as_index=False)[["flights", "cancelled", "departures", "dep_delayed15"]].sum()
    grouped["delayed_pct"] = 100 * grouped["dep_delayed15"] / grouped["departures"]
    grouped["cancelled_pct"] = 100 * grouped["cancelled"] / grouped["flights"]
    return grouped


def ranking(data, label, value, title, color):
    return (
        alt.Chart(data, title=title)
        .mark_bar(color=color, cornerRadiusEnd=3)
        .encode(
            x=alt.X(f"{value}:Q", title=None),
            y=alt.Y(f"{label}:N", sort="-x", title=None, axis=alt.Axis(labelOverlap=False)),
            tooltip=[f"{label}:N", alt.Tooltip(f"{value}:Q", format=",.2f", title=title)],
        )
        .properties(height=250)
    )


def daily_batch():
    days = view("batch_daily")
    if days is None:
        return None
    days = days.copy()
    days["flight_date"] = pd.to_datetime(days["flight_date"])
    days["year"] = days["flight_date"].dt.year
    days["month"] = days["flight_date"].dt.month
    return days


def period_filter(days):
    """The years the Overview covers, next to the state of the data behind the dashboard."""
    low, high = int(days["year"].min()), int(days["year"].max())
    left, right = st.columns([2, 3])
    picked = left.slider("Overview period", low, high, (low, high), key="overview_years") if low < high else (low, high)
    live = view("serving_live_flights")
    speed = "🟢 Speed layer has flights" if live is not None and not live.empty else "⚪ Speed layer idle"
    right.markdown(
        f'<div class="status">🟢 Batch layer through {days["flight_date"].max():%d %b %Y} &nbsp;·&nbsp; {speed}'
        f' &nbsp;·&nbsp; {len(days):,} days &nbsp;·&nbsp; {days["flights"].sum():,.0f} flights</div>',
        unsafe_allow_html=True,
    )
    return picked


def overview_tab(days):
    """The state of the whole network on one screen."""
    if days is None:
        st.info("No overview yet. Run serving.local_serving first.")
        return
    period = period_filter(days)
    selected = days[days["year"].between(*period)]
    latest = selected[selected["year"] == period[1]]
    last_day = latest["flight_date"].max()
    # The same part of the year before, so a year that is not complete is compared fairly
    before = days[(days["year"] == period[1] - 1) & (days["flight_date"] <= last_day - pd.DateOffset(years=1))]
    now, previous = totals(latest), totals(before) if len(before) else None
    yearly = rates(selected, "year")
    minutes = selected.groupby("year").apply(lambda t: totals(t)["minutes"], include_groups=False)

    def change(name):
        return None if previous is None else 100 * (now[name] / previous[name] - 1)

    against = f"{period[1]} vs {period[1] - 1}"
    whole = totals(selected)
    a, b, c, d = st.columns(4)
    kpi(a, "Scheduled flights", f"{whole['flights'] / 1e6:,.1f}M", change("flights"), True, against, list(yearly["flights"]), BLUE)
    kpi(b, "Departed 15+ min late", f"{whole['delayed']:.2f}%", change("delayed"), False, against,
        list(yearly["delayed_pct"]), ORANGE)
    kpi(c, "Cancellation rate", f"{whole['cancelled']:.2f}%", change("cancelled"), False, against,
        list(yearly["cancelled_pct"]), MAGENTA)
    kpi(d, "Avg departure delay", f"{whole['minutes']:.1f} min", change("minutes"), False, against, list(minutes), YELLOW)
    st.write("")

    monthly = rates(selected.assign(when=selected["flight_date"].dt.to_period("M").dt.to_timestamp()), "when")
    # A 12-month average takes the seasons out, so the long trend can be read
    smooth = monthly[["flights", "departures", "dep_delayed15"]].rolling(12, min_periods=1).sum()
    monthly["million"] = monthly["flights"].rolling(12, min_periods=1).mean() / 1e6
    monthly["delayed_pct"] = 100 * smooth["dep_delayed15"] / smooth["departures"]
    x = alt.X("when:T", title=None)
    volume = alt.Chart(monthly).mark_area(color=BLUE, opacity=0.3, line={"color": BLUE}).encode(
        x=x, y=alt.Y("million:Q", title="Flights (million)"),
        tooltip=[alt.Tooltip("when:T", format="%b %Y"), alt.Tooltip("million:Q", format=".2f")])
    late = alt.Chart(monthly).mark_line(color=ORANGE, strokeWidth=2.2).encode(
        x=x, y=alt.Y("delayed_pct:Q", title="Delayed 15+ (%)"),
        tooltip=[alt.Tooltip("when:T", format="%b %Y"), alt.Tooltip("delayed_pct:Q", format=".1f")])
    left, right = st.columns([2, 1])
    card(left, alt.layer(volume, late).resolve_scale(y="independent")
         .properties(height=250, title="12-month average: flights a month (blue), late departures (orange)"))
    reasons = ["carrier", "weather", "nas", "security"]
    shares = pd.DataFrame({
        "reason": ["Carrier", "Weather", "Air system", "Security"],
        "count": [selected[f"cancelled_{r}"].sum() for r in reasons],
    })
    card(right, alt.Chart(shares, title="Cancellations by recorded reason (2003 on)").mark_arc(innerRadius=48, outerRadius=78).encode(
        theta="count:Q",
        color=alt.Color("reason:N", title=None, scale=alt.Scale(range=[BLUE, ORANGE, AQUA, YELLOW]),
                        legend=alt.Legend(orient="right")),
        tooltip=["reason:N", alt.Tooltip("count:Q", format=",")]).properties(height=250))

    cells = rates(selected, ["year", "month"])
    cells["name"] = [MONTHS[m - 1] for m in cells["month"]]
    card(st, alt.Chart(cells, title="Late departures by month and year (%)").mark_rect(stroke="#ffffff").encode(
        x=alt.X("year:O", title=None), y=alt.Y("name:N", sort=MONTHS, title=None, axis=alt.Axis(labelOverlap=False)),
        color=alt.Color("delayed_pct:Q", title="%", scale=alt.Scale(scheme="orangered")),
        tooltip=["year:O", "name:N", alt.Tooltip("delayed_pct:Q", format=".1f")]).properties(height=250))

    hours = csv(ANALYTICS, "departure_hour.csv")
    airlines = csv(ANALYTICS, "top_airlines.csv")
    routes = csv(ANALYTICS, "top_routes.csv")
    left, middle, right = st.columns(3)
    if hours is not None:
        card(left, bars(hours, "departure_hour", "delay_rate_15min", "Late departures by hour (%)", "%").properties(height=250))
    if airlines is not None:
        card(middle, ranking(airlines.head(10).assign(million=lambda t: t["total_flights"] / 1e6),
                             "Reporting_Airline", "million", "Largest airlines (million flights)", BLUE))
    if routes is not None:
        card(right, ranking(routes.head(10).assign(thousand=lambda t: t["total_flights"] / 1e3),
                            "route", "thousand", "Busiest routes (thousand flights)", AQUA))
    st.caption("Hour, airline and route charts come from the historical analysis and do not follow the period filter.")

    events = csv(ANOMALY, "anomaly_events.csv")
    if events is not None:
        events = events[pd.to_datetime(events["start"]).dt.year.between(*period)]
        worst = events.nlargest(8, "excess_cancellations").copy()
        worst["peak_cancel_rate"] *= 100
        worst["reference_event"] = worst["reference_event"].fillna("—")
        section("Largest disruptions")
        table_card(
            worst[["start", "end", "reference_event", "excess_cancellations", "peak_cancel_rate"]],
            hide_index=True,
            use_container_width=True,
            column_config={
                "start": "From",
                "end": "To",
                "reference_event": "Known disruption",
                "excess_cancellations": st.column_config.NumberColumn("Excess cancellations", format="%d"),
                "peak_cancel_rate": st.column_config.ProgressColumn("Peak cancelled (%)", format="%.0f",
                                                                    min_value=0, max_value=100),
            },
        )


st.set_page_config(page_title="AERO", layout="wide")
st.markdown(STYLE, unsafe_allow_html=True)
days = daily_batch()
kibana = f'<a class="pill" href="{KIBANA}" target="_blank">Kibana ↗</a>' if KIBANA else ""
st.markdown(
    '<div class="top"><div class="brand">AERO<span>US domestic air traffic · operations analytics</span></div>'
    f'<div><span class="pill">Lambda architecture</span><span class="pill">Spark · Kafka · Cassandra</span>{kibana}</div></div>',
    unsafe_allow_html=True,
)
overview, live, stream, history, anomalies, model = st.tabs(["Overview", "Live", "Stream", "History", "Abnormal days", "Delay prediction"])
with overview:
    overview_tab(days)
with live:
    live_tab()
with stream:
    stream_tab()
with history:
    history_tab()
with anomalies:
    anomaly_tab()
with model:
    model_tab()
