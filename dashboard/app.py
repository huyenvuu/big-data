"""AERO dashboard: the serving layer, the stream, the historical analysis and the two models.

Folders are given by environment variables:
  AERO_SERVING    output of serving.local_serving
  AERO_ANALYTICS  output of analytics.run_local
  AERO_ANOMALY    output of ml.anomaly_days
  AERO_MODEL      output of ml.delay_prediction, with the exported model in portable/
  AERO_STREAM     output of streaming.window_stats, and of ml.score_stream in predictions/
  AERO_CASSANDRA  host:port of the Cassandra that streaming.window_stats --cassandra writes to (optional)
  AERO_KIBANA_URL address of the Kibana that shows the same stream (optional)
  AERO_SHARED     folder of the small result files: faa/status.json (streaming.faa_status),
                  mr/compare.json (mapreduce.compare), views/boundary.json (streaming.boundary)

Run: streamlit run dashboard/app.py
"""

import datetime as dt
import json
import os
import re
import socket
import sys
import time

import altair as alt
import pandas as pd
import pyarrow.dataset as parquet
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
SHARED = os.environ.get("AERO_SHARED", "output")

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
    section("Live flights compared with usual")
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
                color=alt.Color("layer:N", scale=LAYERS, title="Source"),
                tooltip=[f"{key}:N", "layer:N", alt.Tooltip("percent:Q", format=".1f"),
                         alt.Tooltip("n:Q", title=counted)],
            )
            .properties(height=max(160, 34 * len(grouped)))
        )
    if not charts:
        st.caption(f"Not enough flights per {by.lower()} yet (need {MIN_SAMPLE}).")
        return
    st.caption(
        f"Orange: live flights. Blue: usual rate on the same routes (last 3 years). "
        f"Only {by.lower()}s with {MIN_SAMPLE}+ flights."
    )
    if len(charts) == 2:
        show(*charts)
    else:
        chart_card(charts[0], use_container_width=True)


def ago(moment):
    """How long ago a time (aware datetime, or seconds since 1970) was, in words."""
    if isinstance(moment, dt.datetime):
        moment = moment.timestamp()
    minutes = max(int((time.time() - moment) / 60), 0)
    if minutes < 60:
        return f"{minutes} min ago" if minutes else "just now"
    return f"{minutes // 60} h ago" if minutes < 48 * 60 else f"{minutes // 1440} days ago"


def shared_json(*path):
    """A small result file in the shared folder: (content, when it was written), or (None, None)."""
    name = os.path.join(SHARED, *path)
    try:
        with open(name, encoding="utf-8") as f:
            return json.load(f), os.path.getmtime(name)
    except (FileNotFoundError, OSError, json.JSONDecodeError):
        return None, None


@st.fragment(run_every="30s")
def airport_status():
    """Delays and closures the FAA reports now (streaming.faa_status), with each airport's usual late rate."""
    section("US airports right now (FAA)")
    status, _ = shared_json("faa", "status.json")
    if status is None:
        st.info("No airport status yet. Run: bash run_local.sh faa")
        return
    items = pd.DataFrame(status["items"], columns=["airport", "problem", "detail", "reason", "until", "airlines", "faa_text"])
    items["airlines"] = items["airlines"].astype(bool)
    now, others = items[items["airlines"]].copy(), items[~items["airlines"]]
    closed = now["problem"].str.startswith("Closed")
    polled = dt.datetime.fromisoformat(status["polled_at"])
    a, b, c = st.columns(3)
    a.metric("Airports with delays", now.loc[~closed, "airport"].nunique())
    b.metric("Airport closures", now.loc[closed, "airport"].nunique())
    c.metric("Checked", ago(polled))
    if time.time() - polled.timestamp() > 3600:
        st.warning("This status is old. Run: bash run_local.sh faa")
    if now.empty:
        st.success("No delays or closures reported.")
    else:
        routes = view("batch_route")
        if routes is not None:
            routes = routes.dropna(subset=["dep_delay15_rate"])
            late = (routes["dep_delay15_rate"] * routes["flights"]).groupby(routes["origin"]).sum()
            now["usual"] = now["airport"].map(100 * late / routes.groupby("origin")["flights"].sum())
        else:
            now["usual"] = None
        table_card(
            now[["airport", "problem", "detail", "reason", "until", "usual"]],
            hide_index=True,
            use_container_width=True,
            column_config={
                "airport": "Airport",
                "problem": "Problem",
                "detail": "Detail",
                "reason": "Reason",
                "until": "Until",
                "usual": st.column_config.NumberColumn("Usually leaves late (%)", format="%.0f"),
            },
        )
    if len(others):
        with st.expander(f"{len(others)} notices that only limit some aircraft, not airline flights"):
            st.dataframe(others[["airport", "until", "faa_text"]], hide_index=True, use_container_width=True,
                         column_config={"airport": "Airport", "until": "Until", "faa_text": "FAA notice"})
    if status["missing"]:
        st.caption(f"{status['missing']} older notices are in force but no longer in Kafka.")


@st.fragment(run_every="30s")
def live_tab():
    batch = view("batch_daily")
    serving = view("serving_daily")
    live = view("serving_live_flights")
    if batch is None:
        st.info("No data yet. Run: bash run_local.sh batch")
        return
    watermark = pd.to_datetime(batch["flight_date"]).max()
    st.caption(f"Official data up to **{watermark:%d %b %Y}**. Later days come from the live feed.")

    if live is None or live.empty:
        st.info("No live flights yet. Run: bash run_local.sh live")
    else:
        live["flight_date"] = pd.to_datetime(live["flight_date"])
        day = st.selectbox("Flight date", sorted(live["flight_date"].dt.date.unique(), reverse=True))
        today = live[live["flight_date"].dt.date == day]
        departed = today[today["departed"] == 1]
        a, b, c, d = st.columns(4)
        a.metric("Live flights", f"{len(today):,}")
        b.metric("Departed", f"{len(departed):,}")
        c.metric(
            "Left 15+ min late",
            f"{100 * (departed['departure_delay_minutes'] >= 15).mean():.1f}%" if len(departed) else "n/a",
        )
        d.metric("Cancelled", f"{(today['flight_status'] == 'cancelled').sum():,}")
        st.caption(
            "A sample from the live feed, not every US flight."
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
                "scheduled_departure": "Scheduled departure",
                "departure_delay_minutes": st.column_config.NumberColumn("Delay now (min)", format="%d"),
                "route_avg_dep_delay_minutes": st.column_config.NumberColumn("Usual delay on route (min)", format="%.1f"),
                "route_dep_delay15_rate": st.column_config.NumberColumn("Route usually late (%)", format="%.1f"),
                "route_flights": st.column_config.NumberColumn("Route flights (3 years)", format="%d"),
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
        section("Last 90 days of history, then live")
        st.caption(
            f"A gap means months not published yet. Days under {MIN_SAMPLE} flights are hidden."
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
                    color=alt.Color("layer:N", scale=LAYERS, title="Source"),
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
    "topic": "Prepare Kafka",
    "replay": "Send flights",
    "stream": "Count per hour",
    "score": "Predict delays",  # only in a run with SCORE=1
    "verify": "Check results",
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
                f"Done in {took} s. Check against batch: {checked['windows_that_differ']:,} of "
                f"{checked['windows']:,} airport windows and {airline['windows_that_differ']:,} of "
                f"{airline['windows']:,} airline windows differ."
            )
        else:
            st.success(f"Done in {took} s.")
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
    section("Read from Cassandra")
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


def airline_delays():
    windows = stream_frame("airline_windows")
    if windows is None:
        return
    # The windows overlap, so a flight is in three of them; that leaves each airline's rate as it is
    totals = windows[windows["airline"] != "ZZZ"].groupby("airline")[["departures", "delayed15"]].sum()
    busiest = totals[totals["departures"] > 0].nlargest(15, "departures")
    data = busiest.assign(percent=100 * busiest["delayed15"] / busiest["departures"]).reset_index()
    section("By airline")
    chart_card(
        alt.Chart(data, title="Flights leaving 15+ min late, 15 busiest airlines (%)")
        .mark_bar(color=BLUE, cornerRadiusEnd=3)
        .encode(
            x=alt.X("percent:Q", title="%"),
            y=alt.Y("airline:N", sort="-x", title=None, axis=alt.Axis(labelOverlap=False)),
            tooltip=["airline:N", alt.Tooltip("percent:Q", format=".1f")],
        )
        .properties(height=340),
        use_container_width=True,
    )


@st.fragment(run_every="3s")
def stream_tab():
    progress = progress_frame()
    running = run_status(progress)
    windows = stream_frame("airport_windows")
    if windows is None or progress is None:
        if running:
            st.caption("Charts appear after the first hour is counted.")
        else:
            st.info("No streaming results yet. Run: bash run_local.sh stream")
        return
    windows = windows[windows["origin"] != "ZZZ"].copy()
    windows["window_start"] = pd.to_datetime(windows["window_start"], utc=True).dt.tz_localize(None)
    batches = progress[(progress["query"] == "airport_windows") & (progress["input_rows"] > 0)]
    a, b, c, d = st.columns(4)
    a.metric("Messages from Kafka", f"{batches['input_rows'].sum():,}")
    b.metric("Flights counted", f"{windows['flights'].sum():,}")
    c.metric("Late messages dropped", f"{progress.loc[progress['query'] == 'airport_windows', 'dropped_late'].sum():,}")
    d.metric("Duplicates removed", f"{progress.loc[progress['query'] == 'airport_windows', 'dropped_duplicates'].sum():,}")
    st.caption("Flights replayed from history, counted per hour in airport local time.")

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
    for column, title in (("delay15_rate", "flights leaving 15+ min late (%)"), ("cancel_rate", "cancelled flights (%)")):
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
    section("Alerts: much worse than usual")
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
                "window_start": st.column_config.DatetimeColumn("Hour", format="YYYY-MM-DD HH:mm"),
                "origin": "Airport",
                "flights": "Flights",
                "delay15_rate": st.column_config.NumberColumn("Late (%)", format="%.0f"),
                "usual_delay15_rate": st.column_config.NumberColumn("Usually late (%)", format="%.0f"),
                "cancel_rate": st.column_config.NumberColumn("Cancelled (%)", format="%.0f"),
                "usual_cancel_rate": st.column_config.NumberColumn("Usually cancelled (%)", format="%.1f"),
            },
        )

    airline_delays()

    if len(batches) > 1:  # one micro-batch would be a single dot
        section("Spark processing speed")
        shown = batches.assign(number=range(1, len(batches) + 1))
        show(
            line(shown, "number", "rows_per_second", "Messages processed per second", "Messages/s"),
            line(shown, "number", "state_rows", "Rows Spark keeps in memory", "Rows"),
        )


def history_tab():
    years = csv(ANALYTICS, "delays_by_year.csv")
    if years is None:
        st.info("No analysis results yet. Run analytics.run_local first.")
        return
    low, high = int(years["Year"].min()), int(years["Year"].max())
    start, end = st.slider("Years", low, high, (low, high))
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
        line(y, "Year", "delay_rate_15min", "Flights leaving 15+ min late (%)", "%", ORANGE),
        line(y, "Year", "cancellation_rate", "Cancellation rate", "%", MAGENTA),
    )

    causes = y[y["Year"] >= 2004].melt("Year", list(CAUSES), "cause", "minutes")
    if not causes.empty:
        causes["cause"] = causes["cause"].map(CAUSES)
        chart_card(
            alt.Chart(causes, title="What causes delays (share of delay minutes, 2004 on)")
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

    section("By month, weekday and hour")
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
        bars(data, key, "delay_rate_15min", "Flights leaving 15+ min late (%)", "%", order, ORANGE),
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
        st.info("No results yet. Run: bash run_local.sh batch")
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
    st.caption("Blue: cancelled flights each day. Orange: unusual days for that season.")
    chart_card((base + dots).properties(height=270), use_container_width=True)
    st.caption(
        "Reasons are reported by airlines (from 2003). 'Known event' comes from a short hand-made list."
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
            "excess_cancellations": st.column_config.NumberColumn("Extra cancellations", format="%d"),
            "peak_cancel_rate": st.column_config.NumberColumn("Worst day (%)", format="%.1f"),
            "baseline_at_peak": st.column_config.NumberColumn("Usual (%)", format="%.1f"),
            "main_reason": "Main reason",
            "top_airports": "Worst airports",
            "top_airline": "Airline",
            "top_airline_share": st.column_config.NumberColumn("Airline's share (%)", format="%.0f"),
            "reference_event": "Known event",
        },
    )


@st.cache_resource
def portable_model(folder, changed):
    """The exported model; changed (when model.json was written) loads it again after a new training."""
    return load_portable(folder)


def flight_form():
    section("Try one flight · Logistic regression")
    folder = os.path.join(MODEL, "portable")
    spec = os.path.join(folder, "model.json")
    if not os.path.exists(spec):
        st.info("No exported model yet. Run: bash run_local.sh batch")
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
                 f"{100 * (p - usual):+.1f} points vs average", delta_color="inverse")
    second.metric("Average flight", f"{100 * usual:.1f}%")
    third.metric("Warning from", f"{100 * model.threshold:.0f}%")
    if result["delayed"]:
        st.warning(f"Likely late ({100 * model.threshold:.0f}% or more).")
    else:
        st.success(f"Not likely late (below {100 * model.threshold:.0f}%).")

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
            "group": "Past late rate",
            "percent": st.column_config.NumberColumn("%", format="%.1f"),
        })
    with right:
        table_card(schedule, hide_index=True, use_container_width=True, column_config={
            "input": "Schedule",
            "value": st.column_config.NumberColumn("Value", format="%.0f"),
        })
    low, high = model.spec.get("history_years", ["?", "?"])
    st.caption(
        f"Past rates from {low}–{high}. No history = average ({100 * usual:.1f}%). Weather is not used."
    )


FLIGHT_KEY = ["flight_date", "flight", "origin"]


def scored_frame():
    """Flights scored by ml.score_stream, the latest score of each."""
    scored = stream_frame("predictions")
    if scored is None or scored.empty:
        return None
    scored = scored[scored["origin"] != "ZZZ"].copy()
    scored["scheduled_departure"] = pd.to_datetime(scored["scheduled_departure"], utc=True).dt.tz_localize(None)
    # A flight sent twice may be scored in two micro-batches; keep its latest score
    scored = scored.sort_values("scored_at").drop_duplicates(FLIGHT_KEY, keep="last")
    return with_outcomes(scored, stream_frame("outcomes"))


def with_outcomes(scored, outcomes):
    """Fill in the arrival delays that ml.score_stream learned after scoring (the `landed` messages)."""
    if outcomes is None or outcomes.empty:
        return scored
    arrived = outcomes[FLIGHT_KEY + ["arrival_delay_minutes"]].dropna(subset=["arrival_delay_minutes"])
    arrived = arrived.drop_duplicates(FLIGHT_KEY, keep="last").rename(columns={"arrival_delay_minutes": "arrived"})
    for key in FLIGHT_KEY:
        arrived[key] = arrived[key].astype(scored[key].dtype)
    merged = scored.merge(arrived, on=FLIGHT_KEY, how="left")
    merged["arrival_delay_minutes"] = merged["arrival_delay_minutes"].fillna(merged["arrived"])
    return merged.drop(columns="arrived")


def outcome_check(scored):
    """Predictions against what happened, for the flights whose arrival is known."""
    known = scored[scored["arrival_delay_minutes"].notna()].copy()
    if len(known) < MIN_SAMPLE:
        return
    known["late"] = (known["arrival_delay_minutes"] >= 15).astype(int)
    flagged = known["predicted_delayed"] == 1
    section("Prediction vs reality")
    a, b, c = st.columns(3)
    a.metric("Actually late", f"{100 * known['late'].mean():.1f}%")
    b.metric("Predicted late that were late", f"{100 * known.loc[flagged, 'late'].mean():.1f}%" if flagged.any() else "n/a")
    c.metric("Late flights caught",
             f"{100 * flagged[known['late'] == 1].mean():.1f}%" if known["late"].any() else "n/a")
    known["bin"] = (known["delay_probability"] * 10).clip(upper=9).astype(int)
    bins = known.groupby("bin").agg(flights=("late", "size"), predicted=("delay_probability", "mean"), observed=("late", "mean"))
    bins = bins[bins["flights"] >= MIN_SAMPLE].assign(predicted=lambda t: 100 * t["predicted"],
                                                      observed=lambda t: 100 * t["observed"])
    if len(bins) >= 2:
        top = float(bins[["predicted", "observed"]].max().max())
        diagonal = alt.Chart(pd.DataFrame({"x": [0, top], "y": [0, top]})).mark_line(color="#c2c2c2").encode(x="x:Q", y="y:Q")
        points = alt.Chart(bins.reset_index()).mark_line(color=ORANGE, point=True).encode(
            x=alt.X("predicted:Q", title="Predicted chance (%)"),
            y=alt.Y("observed:Q", title="Actually late (%)"),
            tooltip=[alt.Tooltip("predicted:Q", format=".1f"), alt.Tooltip("observed:Q", format=".1f"), "flights:Q"],
        )
        chart_card((diagonal + points).properties(height=250, title="Predicted chance vs real late rate (grey = perfect)"),
                   use_container_width=True)
    st.caption(f"{len(known):,} flights. Cancelled and diverted ones are left out.")
    if "schedule_probability" in known and known["schedule_probability"].notna().any():
        models_compared(known)


def auc(late, probability):
    """ROC AUC from the ranks of the late flights."""
    positives = late.sum()
    negatives = len(late) - positives
    if not positives or not negatives:
        return None
    return (probability.rank()[late == 1].sum() - positives * (positives + 1) / 2) / (positives * negatives)


def models_compared(known):
    rows = []
    for name, probability, flag in (("Logistic regression", "schedule_probability", "schedule_flagged"),
                                    ("LightGBM", "delay_probability", "predicted_delayed")):
        flagged = known[flag] == 1
        rows.append({
            "model": name,
            "auc": auc(known["late"], known[probability]),
            "flagged": 100 * flagged.mean(),
            "right": 100 * known.loc[flagged, "late"].mean() if flagged.any() else None,
            "found": 100 * flagged[known["late"] == 1].mean() if known["late"].any() else None,
        })
    section("Logistic regression vs LightGBM, same flights")
    table_card(
        pd.DataFrame(rows),
        hide_index=True,
        use_container_width=True,
        column_config={
            "model": "Model",
            "auc": st.column_config.NumberColumn("ROC AUC", format="%.3f"),
            "flagged": st.column_config.NumberColumn("Predicted late (%)", format="%.1f"),
            "right": st.column_config.NumberColumn("Right when saying late (%)", format="%.1f"),
            "found": st.column_config.NumberColumn("Late flights caught (%)", format="%.1f"),
        },
    )


@st.fragment(run_every="10s")
def scored_flights():
    scored = scored_frame()
    name = "LightGBM" if scored is not None and "schedule_probability" in scored else "Logistic regression"
    section("Replayed flights" if scored is None else f"Replayed flights · {name}")
    if scored is None:
        st.info("No scored flights yet. Run: bash run_local.sh stream")
        return
    a, b, c = st.columns(3)
    a.metric("Flights scored", f"{len(scored):,}")
    b.metric("Predicted late", f"{100 * scored['predicted_delayed'].mean():.1f}%")
    c.metric("Average chance", f"{100 * scored['delay_probability'].mean():.1f}%")
    busiest = scored["origin"].value_counts().head(30).index.tolist()
    airport = st.selectbox("Departure airport", ["All airports"] + busiest, key="scored_airport")
    shown = scored if airport == "All airports" else scored[scored["origin"] == airport]
    # 20 bins of 5 points each; a probability of 1 goes into the last one
    counts = (shown["delay_probability"] * 20).astype(int).clip(upper=19).value_counts()
    histogram = pd.DataFrame({"from": counts.index * 5, "to": counts.index * 5 + 5, "flights": counts.values})
    chart_card(
        alt.Chart(histogram, title=f"{airport}: flights by predicted chance ({name})")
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
    columns = ["scheduled_departure", "flight", "origin", "dest", "percent", "flagged", "arrival_delay_minutes"]
    if "schedule_probability" in shown:
        shown = shown.assign(schedule=100 * shown["schedule_probability"])
        columns.insert(5, "schedule")
    table_card(
        shown[columns],
        hide_index=True,
        use_container_width=True,
        column_config={
            "scheduled_departure": st.column_config.DatetimeColumn("Scheduled departure", format="YYYY-MM-DD HH:mm"),
            "flight": "Flight",
            "origin": "From",
            "dest": "To",
            "percent": st.column_config.ProgressColumn(f"{name} chance (%)", format="%.0f", min_value=0, max_value=100),
            "flagged": st.column_config.CheckboxColumn("Predicted late"),
            "schedule": st.column_config.NumberColumn("Logistic regression (%)", format="%.0f"),
            "arrival_delay_minutes": st.column_config.NumberColumn("Real arrival delay (min)", format="%d"),
        },
    )
    st.caption("The 200 riskiest flights.")
    outcome_check(scored)


# The models' inputs in words
INPUT_NAMES = {
    "Month": "Month", "DayOfWeek": "Day of week", "dep_hour": "Departure hour", "arr_hour": "Arrival hour",
    "Distance": "Distance", "CRSElapsedTime": "Flight duration", "origin_hour_departures": "Traffic at departure airport",
    "dest_hour_arrivals": "Traffic at arrival airport", "airline_rate": "Airline: past late rate",
    "origin_rate": "Departure airport: past late rate", "dest_rate": "Arrival airport: past late rate",
    "origin_hour_rate": "Departure airport and hour: past late rate",
    "dest_hour_rate": "Arrival airport and hour: past late rate", "route_rate": "Route: past late rate",
    "airline_origin_rate": "Airline at departure airport: past late rate", "flight_rate": "Flight number: past late rate",
    "inbound_dep_delay": "Previous flight: departure delay", "inbound_arr_delay": "Previous flight: arrival delay",
    "inbound_overdue": "Previous flight: overdue", "turnaround": "Time on ground before this flight",
    "expected_late": "Expected delay from a late aircraft", "inbound_expected_delay": "Previous flight: expected delay",
    "inbound_waiting": "Previous flight: waiting to leave", "inbound_state": "Previous flight: not left, in the air or landed",
    "earlier_delay": "Flight before the previous one: delay",
    "earlier_turnaround": "Time on ground before the previous flight", "aircraft_leg": "Aircraft's flights earlier that day",
    "airline_code": "Airline", "origin_code": "Departure airport", "dest_code": "Arrival airport",
    **{f"{group}_{what}": f"{where}: {measure}, last 3 h"
       for group, where in (("origin", "Departure airport"), ("dest", "Arrival airport"), ("airline", "Airline"),
                            ("airline_origin", "Airline at departure airport"))
       for what, measure in (("departures", "flights"), ("late_rate", "late share"), ("delay", "average delay"),
                             ("cancelled", "cancellations"))},
}


def inputs_chart(folder, title):
    importance = csv(folder, "feature_importance.csv").head(8)
    importance["input"] = importance["feature"].map(INPUT_NAMES).fillna(importance["feature"])
    return (
        alt.Chart(importance, title=title)
        .mark_bar(color=BLUE, cornerRadiusEnd=3)
        .encode(x=alt.X("importance:Q", title="Share of importance"),
                y=alt.Y("input:N", sort="-x", title=None, axis=alt.Axis(labelLimit=320, labelOverlap=False)),
                tooltip=["input:N", alt.Tooltip("importance:Q", format=".3f")])
        .properties(height=270)
    )


def thresholds():
    """The probability each model says "late" from, as written when it was trained."""
    found = {}
    for name, path in (("Logistic regression", os.path.join(MODEL, "run_info.json")),
                       ("LightGBM", os.path.join(MODEL, "same_day", "meta.json"))):
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                found[name] = json.load(f)["threshold"]
    return found


def two_models():
    """The models that make predictions, side by side on the same test year."""
    metrics = csv(MODEL, "metrics.csv")
    if metrics is None:
        return
    with open(os.path.join(MODEL, "run_info.json"), encoding="utf-8") as f:
        info = json.load(f)
    folder = os.path.join(MODEL, "same_day")
    same_day = csv(folder, "metrics.csv")

    def row(frame, name, model, when, uses, used_for):
        test = frame[frame["split"].str.startswith("test") & (frame["model"] == name)].iloc[0]
        return {"model": model, "when": when, "uses": uses, "used_for": used_for, "roc_auc": test["roc_auc"],
                "top10": 100 * test["top10pct_delay_rate"]}

    limits = thresholds()
    rows = [row(metrics, info["best_model"], info["best_model"], "Any time before", "Schedule and past years",
                "Trying one flight")]
    rows[0]["late_from"] = 100 * info["threshold"]
    if same_day is not None:
        with open(os.path.join(folder, "meta.json"), encoding="utf-8") as f:
            meta = json.load(f)
        rows.append(row(same_day, meta["model"], "LightGBM", f"{meta['horizon_minutes'] // 60} hours before departure",
                        "The same, plus today's delays", "Replayed flights"))
        rows[-1]["late_from"] = 100 * limits["LightGBM"]
    section("Will the flight arrive 15+ minutes late?")
    table_card(
        pd.DataFrame(rows),
        hide_index=True,
        use_container_width=True,
        column_config={
            "model": "Model",
            "when": "Predicts",
            "uses": "Uses",
            "used_for": "Used for",
            "late_from": st.column_config.NumberColumn('Says "late" from', format="%.0f%%"),
            "roc_auc": st.column_config.NumberColumn("ROC AUC", format="%.3f"),
            "top10": st.column_config.NumberColumn("Late among riskiest 10% (%)", format="%.0f"),
        },
    )
    st.caption(f"Tested on {info['test_year']}. ROC AUC: 0.5 = guessing, 1 = perfect. "
               f"Truly late = arrived 15+ minutes late.")
    if same_day is not None:
        chart_card(inputs_chart(folder, "LightGBM: what matters most"), use_container_width=True)


@st.fragment
def sample_check():
    """Ten replayed flights drawn at random: what each model said, and what happened."""
    scored = scored_frame()
    if scored is None:
        return
    known = scored[scored["arrival_delay_minutes"].notna()]
    if known.empty:
        return
    late = known["arrival_delay_minutes"].astype(float) >= 15
    models = [("Logistic regression", "delay_probability", "predicted_delayed")]
    if "schedule_probability" in known:
        models = [("LightGBM", "delay_probability", "predicted_delayed"),
                  ("Logistic regression", "schedule_probability", "schedule_flagged")]
    section("10 random replayed flights: prediction vs reality")
    seed = st.session_state.setdefault("sample_seed", 1)
    if st.button("Show 10 other flights", key="sample_again"):
        seed = st.session_state["sample_seed"] = seed + 1
    pick = known.sample(min(10, len(known)), random_state=seed).sort_values("scheduled_departure")
    actual = pick["arrival_delay_minutes"].astype(float)
    table = pd.DataFrame({
        "departure": pick["scheduled_departure"].dt.strftime("%d %b %H:%M"),
        "flight": pick["flight"],
        "route": pick["origin"] + " → " + pick["dest"],
    })
    for name, probability, flag in models:
        table[name] = [f"{'✅' if bool(f) == (a >= 15) else '❌'} {'late' if f else 'on time'} ({100 * p:.0f}%)"
                       for p, f, a in zip(pick[probability], pick[flag], actual)]
    table["reality"] = [f"late {a:.0f} min" if a >= 15 else "on time" for a in actual]
    headers = {"departure": "Scheduled departure", "flight": "Flight", "route": "Route", "reality": "What happened"}
    headers.update({name: f"{name} (late from {100 * value:.0f}%)" for name, value in thresholds().items() if name in table})
    table_card(table, hide_index=True, use_container_width=True, column_config=headers)
    right = ", ".join(f"{name} {100 * ((known[flag] == 1) == late).mean():.0f}%" for name, _, flag in models)
    st.caption(
        f"✅ = right, ❌ = wrong. Right on all {len(known):,} flights: {right}. "
        f"Always saying 'on time' would be right {100 * (~late).mean():.0f}%."
    )


def model_tab():
    two_models()
    sample_check()
    flight_form()
    scored_flights()
    model_results()


def model_results():
    metrics = csv(MODEL, "metrics.csv")
    if metrics is None:
        st.info("No model results yet. Run: bash run_local.sh batch")
        return
    with open(os.path.join(MODEL, "run_info.json"), encoding="utf-8") as f:
        info = json.load(f)
    name = info["best_model"]
    section("Details: the schedule-only models")
    years = " and ".join(str(year) for year in info["train_years"])
    st.caption(f"Trained on {years}, chosen on {info['validation_year']}, tested on {info['test_year']}.")
    test = metrics[metrics["split"].str.startswith("test")].copy()
    scores = test.set_index("model")
    best = scores.loc[name]
    flagged = csv(MODEL, "thresholds_test.csv")
    flagged = flagged[(flagged["threshold"] - info["threshold"]).abs() < 1e-9].iloc[0]
    st.caption(
        f"{name} warns from {100 * info['threshold']:.0f}%: it warns on {100 * flagged['flagged_share']:.0f}% of flights, "
        f"catches {100 * flagged['recall']:.0f}% of late ones and is right {100 * flagged['precision']:.0f}% of the time. "
        f"{100 * best['delay_rate']:.0f}% of all flights are late."
    )
    test["top10pct_delay_rate"] *= 100
    table_card(
        test[["model", "roc_auc", "pr_auc", "brier", "log_loss", "top10pct_delay_rate", "top10pct_lift"]],
        hide_index=True,
        use_container_width=True,
        column_config={
            "model": "Model",
            "roc_auc": st.column_config.NumberColumn("ROC AUC", format="%.3f"),
            "pr_auc": st.column_config.NumberColumn("PR AUC", format="%.3f"),
            "brier": st.column_config.NumberColumn("Brier (lower is better)", format="%.4f"),
            "log_loss": st.column_config.NumberColumn("Log loss (lower is better)", format="%.4f"),
            "top10pct_delay_rate": st.column_config.NumberColumn("Late among riskiest 10% (%)", format="%.1f"),
            "top10pct_lift": st.column_config.NumberColumn("Times the average", format="%.2f"),
        },
    )
    calibration = csv(MODEL, "calibration_test.csv")
    calibration["predicted"] *= 100
    calibration["observed"] *= 100
    calibration = calibration[calibration["flights"] >= 500]
    top = float(calibration[["predicted", "observed"]].max().max())
    diagonal = alt.Chart(pd.DataFrame({"x": [0, top], "y": [0, top]})).mark_line(color="#c2c2c2").encode(x="x:Q", y="y:Q")
    points = alt.Chart(calibration).mark_line(color=BLUE, point=True).encode(
        x=alt.X("predicted:Q", title="Predicted chance (%)"),
        y=alt.Y("observed:Q", title="Actually late (%)"),
        tooltip=[alt.Tooltip("predicted:Q", format=".1f"), alt.Tooltip("observed:Q", format=".1f"), "flights:Q"],
    )
    show((diagonal + points).properties(height=270, title=f"{name}: predicted vs real (grey = perfect)"),
         inputs_chart(MODEL, "Gradient boosted trees: top inputs (comparison only)"))
    st.caption("Blue below grey: the model overestimates the risk.")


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
    picked = left.slider("Years", low, high, (low, high), key="overview_years") if low < high else (low, high)
    live = view("serving_live_flights")
    speed = "🟢 Live feed on" if live is not None and not live.empty else "⚪ No live feed"
    right.markdown(
        f'<div class="status">🟢 Data up to {days["flight_date"].max():%d %b %Y} &nbsp;·&nbsp; {speed}'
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
         .properties(height=250, title="Flights per month (blue) and late departures % (orange), 12-month average"))
    reasons = ["carrier", "weather", "nas", "security"]
    shares = pd.DataFrame({
        "reason": ["Carrier", "Weather", "Air system", "Security"],
        "count": [selected[f"cancelled_{r}"].sum() for r in reasons],
    })
    card(right, alt.Chart(shares, title="Why flights were cancelled (2003 on)").mark_arc(innerRadius=48, outerRadius=78).encode(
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
                "reference_event": "Known event",
                "excess_cancellations": st.column_config.NumberColumn("Extra cancellations", format="%d"),
                "peak_cancel_rate": st.column_config.ProgressColumn("Peak cancelled (%)", format="%.0f",
                                                                    min_value=0, max_value=100),
            },
        )


def recorded(*path):
    """A file of docs/, next to dashboard/ in the repository and next to app.py in the image."""
    here = os.path.dirname(os.path.abspath(__file__))
    for root in (os.path.dirname(here), here):
        name = os.path.join(root, "docs", *path)
        if os.path.exists(name):
            return name
    return None


def rows_in(folder):
    """(rows, when last written) of a Parquet folder without reading it, or (0, None)."""
    try:
        return parquet.dataset(folder).count_rows(), os.path.getmtime(folder)
    except (FileNotFoundError, OSError, ValueError):
        return 0, None


RECORDED = "12 Dec 2026"  # the run behind docs/cluster/evidence/mapreduce_compare.json


def mapreduce_report():
    """mapreduce.compare's last report, else the one recorded in docs/. Returns (report, when written)."""
    report, written = shared_json("mr", "compare.json")
    if report is None and recorded("cluster", "evidence", "mapreduce_compare.json"):
        with open(recorded("cluster", "evidence", "mapreduce_compare.json"), encoding="utf-8") as f:
            report = json.load(f)
    return report, written


@st.fragment(run_every="10s")
def system_parts(days):
    """Each part of the pipeline with the last result it left."""
    parts = []

    def part(name, what, result, written, good=True):
        mark = "⚪ not run" if result is None else "✅ ok" if good else "❌ differs"
        parts.append({"state": mark, "part": name, "what": what, "result": result or "",
                      "written": ago(written) if written else ""})

    history = None
    if days is not None:
        history = f"{days['flights'].sum():,.0f} flights, up to {days['flight_date'].max():%d %b %Y}"
    part("History", "Batch layer", history, rows_in(os.path.join(SERVING, "batch_daily"))[1])

    boundary, written = shared_json("views", "boundary.json")
    moved = boundary and boundary.get("boundary")
    part("Stream moved into history", "Batch layer", f"days up to {moved}" if moved else None, written)

    report, written = mapreduce_report()
    differ = None if report is None else report["dates_differing_mapreduce_vs_spark"]
    part("MapReduce check", "Batch layer", None if report is None else f"{differ} of {report['dates']} days differ from Spark",
         written, not differ)
    if report is not None and not written:
        parts[-1]["written"] = RECORDED

    replayed = json_file("replay.json")
    part("Replay into Kafka", "Speed layer",
         f"{replayed['sent']:,} of {replayed['messages']:,} messages sent" if replayed else None,
         os.path.getmtime(os.path.join(STREAM, "replay.json")) if replayed else None)
    windows, written = rows_in(os.path.join(STREAM, "airport_windows"))
    part("Counting per hour", "Speed layer", f"{windows:,} airport hours" if windows else None, written)
    scored, written = rows_in(os.path.join(STREAM, "predictions"))
    part("Delay predictions", "Speed layer", f"{scored:,} flights" if scored else None, written)

    checked = json_file("verification.json")
    written = os.path.getmtime(os.path.join(STREAM, "verification.json")) if checked else None
    for name, found in (("Stream equals batch", checked), ("Elasticsearch equals batch", (checked or {}).get("elasticsearch"))):
        result, differ = None, 0
        if found:
            groups = [found.get("airport_windows", found), found["airline_windows"]]
            differ = sum(g["windows_that_differ"] for g in groups)
            result = f"{differ:,} of {sum(g['windows'] for g in groups):,} results differ"
        part(name, "Check", result, written, not differ)

    flights, written = rows_in(os.path.join(SERVING, "serving_live_flights"))
    part("Live flights", "Live source", f"{flights:,} flights (AviationStack)" if flights else None, written)
    status, written = shared_json("faa", "status.json")
    part("Airport status", "Live source", f"{len(status['items'])} notices (FAA)" if status else None, written)

    section("What has run")
    table_card(
        pd.DataFrame(parts)[["state", "part", "what", "result", "written"]],
        hide_index=True,
        use_container_width=True,
        height=35 * (len(parts) + 1) + 3,
        column_config={"state": "State", "part": "Part", "what": "Layer", "result": "Last result", "written": "Written"},
    )


def mapreduce_chart():
    report, written = mapreduce_report()
    if report is None:
        return
    section("MapReduce vs Spark: same job, same data")
    differ = report["dates_differing_mapreduce_vs_spark"]
    data = pd.DataFrame({"engine": ["MapReduce", "Spark"],
                         "seconds": [report["mapreduce_seconds"], report["spark_seconds_same_csv"]]})
    base = alt.Chart(data).encode(y=alt.Y("engine:N", title=None, sort=None, axis=alt.Axis(labelOverlap=False)),
                                  x=alt.X("seconds:Q", title="Seconds"))
    bar = base.mark_bar(color=BLUE, cornerRadiusEnd=4).encode(
        tooltip=["engine:N", alt.Tooltip("seconds:Q", format=".1f")])
    label = base.mark_text(align="left", dx=6, fontSize=13, color="#334155").encode(
        text=alt.Text("seconds:Q", format=".1f"))
    left, right = st.columns([2, 1])
    card(left, (bar + label).properties(height=190, title="Seconds to count flights per day"))
    right.metric("Days with a different result", f"{differ} of {report['dates']}")
    right.metric("Flights read", f"{report['flights']:,}")
    when = "" if written else f"Recorded run, {RECORDED}. "
    st.caption(f"{when}Not an equal race: MapReduce ran in one process, Spark on 2 executors already started.")


def cap_results():
    """docs/cap/results.md as rows, each marked with what the request got."""
    path = recorded("cap", "results.md")
    if path is None:
        return None
    with open(path, encoding="utf-8") as f:
        text = f.read()
    steps = dict(re.findall(r"(\d) ([^;.|]+)[;.]", re.search(r"Steps: (.+?\.)\n", text, re.S).group(1)))
    rows, newest = [], None
    for step, node, operation, level, result in re.findall(
            r"^\| (\d) \| (node\d) \| (\w+(?: [\d.]+)?) \| (\w+) \| (.+?) \|$", text, re.M):
        kind, _, value = operation.partition(" ")
        if "refused" in result:
            got, label = "Refused", "refused"
        elif kind == "write":
            got, label, newest = "Answered", f"{value} saved", float(value)
        else:
            value = re.search(r"[\d.]+", result).group()
            fresh = float(value) == newest
            got, label = ("Answered" if fresh else "Old value"), (value if fresh else f"{value} (old)")
        rows.append({"situation": f"{step}. {steps[step].strip()}: {node}", "kind": kind, "level": level,
                     "got": got, "label": label})
    return pd.DataFrame(rows)


def cap_chart():
    results = cap_results()
    if results is None:
        return
    section("CAP test: 3 Cassandra nodes, some cut off from the network")
    charts = []
    for kind, title in (("write", "Writing"), ("read", "Reading")):
        data = results[results["kind"] == kind]
        base = alt.Chart(data).encode(
            x=alt.X("level:N", title="Copies that must answer", sort=["ONE", "QUORUM", "ALL"],
                    scale=alt.Scale(domain=["ONE", "QUORUM", "ALL"]), axis=alt.Axis(labelAngle=0, orient="top")),
            y=alt.Y("situation:N", title=None, sort=None, axis=alt.Axis(labelLimit=240, labelOverlap=False)))
        tiles = base.mark_rect(stroke="white", strokeWidth=3, cornerRadius=4).encode(
            color=alt.Color("got:N", title=None, scale=alt.Scale(
                domain=["Answered", "Old value", "Refused"], range=["#bfe6d2", "#ffd58a", "#f3b4b4"]),
                legend=alt.Legend(orient="bottom")),
            tooltip=["situation:N", "level:N", "got:N", "label:N"])
        words = base.mark_text(fontSize=12, color="#1e293b").encode(text="label:N")
        charts.append((tiles + words).properties(title=title, height=36 * data["situation"].nunique() + 150))
    show(*charts)
    st.caption("ONE always answered, sometimes with an old value. QUORUM (2 of 3) refused when too few nodes could be reached. "
               "In step 5 QUORUM is old too: 0.70 had been saved on one node only.")


def system_tab(days):
    system_parts(days)
    mapreduce_chart()
    cap_chart()


st.set_page_config(page_title="AERO", layout="wide")
st.markdown(STYLE, unsafe_allow_html=True)
days = daily_batch()
kibana = f'<a class="pill" href="{KIBANA}" target="_blank">Kibana ↗</a>' if KIBANA else ""
st.markdown(
    '<div class="top"><div class="brand">AERO<span>US domestic air traffic · operations analytics</span></div>'
    f'<div><span class="pill">Lambda architecture</span><span class="pill">Spark · Kafka · Cassandra</span>{kibana}</div></div>',
    unsafe_allow_html=True,
)
overview, live, stream, history, anomalies, model, system = st.tabs(
    ["Overview", "Live flights", "Replayed flights", "History", "Unusual days", "Delay prediction", "System"])
with overview:
    overview_tab(days)
with live:
    airport_status()
    live_tab()
with stream:
    stream_tab()
with history:
    history_tab()
with anomalies:
    anomaly_tab()
with model:
    model_tab()
with system:
    system_tab(days)
