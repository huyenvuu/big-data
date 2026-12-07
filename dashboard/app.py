"""AERO dashboard: the serving layer, the stream, the historical analysis and the two models.

Folders are given by environment variables:
  AERO_SERVING    output of serving.local_serving
  AERO_ANALYTICS  output of analytics.run_local
  AERO_ANOMALY    output of ml.anomaly_days
  AERO_MODEL      output of ml.delay_prediction
  AERO_STREAM     output of streaming.window_stats
  AERO_CASSANDRA  host:port of the Cassandra that streaming.window_stats --cassandra writes to (optional)

Run: streamlit run dashboard/app.py
"""

import json
import os
import socket
import time

import altair as alt
import pandas as pd
import streamlit as st

SERVING = os.environ.get("AERO_SERVING", "output/serving")
ANALYTICS = os.environ.get("AERO_ANALYTICS", "analytics/output")
ANOMALY = os.environ.get("AERO_ANOMALY", "ml/output/anomaly")
MODEL = os.environ.get("AERO_MODEL", "ml/output/delay_model")
STREAM = os.environ.get("AERO_STREAM", "output/stream")
CASSANDRA = os.environ.get("AERO_CASSANDRA")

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


def bars(data, x, y, title, y_title, x_sort=None):
    return (
        alt.Chart(data, title=title)
        .mark_bar(color=BLUE, cornerRadiusEnd=3)
        .encode(
            x=alt.X(f"{x}:O", title=None, sort=x_sort),
            y=alt.Y(f"{y}:Q", title=y_title),
            tooltip=[alt.Tooltip(f"{x}:O"), alt.Tooltip(f"{y}:Q", format=",.2f", title=y_title)],
        )
        .properties(height=260)
    )


def line(data, x, y, title, y_title):
    return (
        alt.Chart(data, title=title)
        .mark_line(color=BLUE, strokeWidth=2, point=True)
        .encode(
            x=alt.X(f"{x}:O", title=None),
            y=alt.Y(f"{y}:Q", title=y_title),
            tooltip=[alt.Tooltip(f"{x}:O"), alt.Tooltip(f"{y}:Q", format=",.2f", title=y_title)],
        )
        .properties(height=260)
    )


def show(left, right):
    a, b = st.columns(2)
    a.altair_chart(left, use_container_width=True)
    b.altair_chart(right, use_container_width=True)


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
        st.dataframe(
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

    if serving is not None:
        serving["flight_date"] = pd.to_datetime(serving["flight_date"])
        recent = serving[serving["flight_date"] > watermark - pd.Timedelta(days=90)].copy()
        recent["Departed 15+ min late (%)"] = (100 * recent["dep_delayed15"] / recent["departures"]).where(
            recent["departures"] >= MIN_SAMPLE
        )
        recent["Cancelled (%)"] = (100 * recent["cancelled"] / recent["flights"]).where(recent["flights"] >= MIN_SAMPLE)
        st.subheader("Unified view: last 90 batch days, then the speed layer")
        st.caption(
            f"A gap between the layers means BTS has not published those months and the speed layer was not running. "
            f"A rate is drawn only for days with at least {MIN_SAMPLE} flights behind it."
        )
        # one date range for both charts, so a layer without a point on one of them still keeps its place
        first, last = recent["flight_date"].min(), recent["flight_date"].max() + pd.Timedelta(days=1)
        span = [alt.DateTime(year=d.year, month=d.month, date=d.day) for d in (first, last)]
        for column, base in (("Departed 15+ min late (%)", "departures"), ("Cancelled (%)", "flights")):
            st.altair_chart(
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
    names = list(STEPS)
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
    if "broker_killed" in started:
        st.warning(
            f"A Kafka broker was killed on purpose {started['broker_killed'] - events[0]['time']} s "
            "into the run. The other two keep copies of its partitions and take over."
        )
    if "executor_deleted" in started:
        st.warning(
            f"An executor was deleted on purpose {started['executor_deleted'] - events[0]['time']} s "
            "into the run. Spark replaces it and the job goes on."
        )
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
    st.subheader("Serving store")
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
        st.dataframe(frame, hide_index=True, use_container_width=True)


@st.fragment(run_every="3s")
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
    for column, title in (("delay15_rate", "Departed 15+ min late (%)"), ("cancel_rate", "Cancelled (%)")):
        data = chosen.assign(percent=100 * chosen[column])
        st.altair_chart(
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
    st.subheader("Alerts: airport hours far above the airport's usual level")
    if found is None:
        st.caption("No alerts. They need the job to be started with --baseline.")
    else:
        found = found[found["origin"] != "ZZZ"].copy()
        found["window_start"] = pd.to_datetime(found["window_start"], utc=True).dt.tz_localize(None)
        for column in ("delay15_rate", "usual_delay15_rate", "cancel_rate", "usual_cancel_rate"):
            found[column] *= 100
        st.dataframe(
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

    st.subheader("Micro-batches")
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
        line(y, "Year", "avg_departure_delay", "Average departure delay", "Minutes"),
    )
    show(
        line(y, "Year", "delay_rate_15min", "Departures delayed 15+ minutes", "%"),
        line(y, "Year", "cancellation_rate", "Cancellation rate", "%"),
    )

    causes = y[y["Year"] >= 2004].melt("Year", list(CAUSES), "cause", "minutes")
    if not causes.empty:
        causes["cause"] = causes["cause"].map(CAUSES)
        st.altair_chart(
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
            .properties(height=300),
            use_container_width=True,
        )

    st.subheader("Cycles, all years")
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
        bars(data, key, "delay_rate_15min", "Departures delayed 15+ minutes", "%", order),
        bars(data, key, "cancellation_rate", "Cancellation rate", "%", order),
    )

    st.subheader("Largest airlines and busiest routes, all years")
    for name, key, label in (("top_airlines.csv", "Reporting_Airline", "Airline code"), ("top_routes.csv", "route", "Route")):
        data = csv(ANALYTICS, name)
        st.dataframe(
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
    st.altair_chart((base + dots).properties(height=320), use_container_width=True)
    st.caption(
        "Reasons are the codes the airlines reported, available from June 2003. 'Known disruption' is matched "
        "against a short hand-made list (ml/reference_events.csv), so an empty cell does not mean nothing happened."
    )

    events["start"] = pd.to_datetime(events["start"])
    e = events[events["start"].dt.year.between(start, end)].copy()
    for column in ("peak_cancel_rate", "baseline_at_peak", "main_reason_share", "top_airline_share"):
        e[column] *= 100
    e["reference_event"] = e["reference_event"].fillna("")
    st.dataframe(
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


def model_tab():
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
    st.dataframe(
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
        .properties(height=320)
    )
    title = f"Calibration of {info['best_model'].lower()} on {info['test_year']} (grey: perfect)"
    show((diagonal + points).properties(height=320, title=title), features)
    st.caption("Where the blue line falls below the grey one, the model overstates the risk. Do not read high probabilities literally.")


st.set_page_config(page_title="AERO", layout="wide")
st.title("AERO: US domestic air traffic")
live, stream, history, anomalies, model = st.tabs(["Live", "Stream", "History", "Abnormal days", "Delay prediction"])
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
