"""Build the AERO Kibana dashboard in a running Kibana, then export it to aero.ndjson.

The charts are defined here, readable; Kibana stores them in its own format, which the export
writes out for elasticsearch/setup.sh to import. Run after changing a chart:
  python elasticsearch/kibana/make_dashboard.py --kibana http://localhost:5601
"""

import argparse
import json
import os

import requests

HEADERS = {"kbn-xsrf": "true", "Content-Type": "application/json"}
DASHBOARD = "aero-speed-layer"
# The week stream-demo.sh replays by default, the IT outage of 19 July 2024 inside it
TIME_FROM, TIME_TO = "2024-07-15T00:00:00.000Z", "2024-07-22T00:00:00.000Z"

DATA_VIEWS = {
    "aero-airport-windows": ("AERO airport windows", "window_start"),
    "aero-airline-windows": ("AERO airline windows", "window_start"),
    "aero-alerts": ("AERO alerts", "window_start"),
    "aero-delay-predictions": ("AERO delay predictions", "scheduled_departure"),
}
PERCENT = {"id": "percent", "params": {"decimals": 1}}


def view_id(index):
    return f"{index}-view"


# Lens columns -------------------------------------------------------------------------------------

def hourly(field):
    return {"label": "Hour", "customLabel": True, "dataType": "date", "operationType": "date_histogram",
            "sourceField": field, "isBucketed": True, "scale": "interval",
            "params": {"interval": "1h", "includeEmptyRows": True, "dropPartials": False}}


def total(field, label):
    return {"label": label, "customLabel": True, "dataType": "number", "operationType": "sum", "sourceField": field,
            "isBucketed": False, "scale": "ratio", "params": {"emptyAsNull": True}}


def highest(field, label, number_format=None):
    column = {"label": label, "customLabel": True, "dataType": "number", "operationType": "max", "sourceField": field,
              "isBucketed": False, "scale": "ratio", "params": {"emptyAsNull": True}}
    if number_format:
        column["params"]["format"] = number_format
    return column


def count(label):
    return {"label": label, "customLabel": True, "dataType": "number", "operationType": "count",
            "sourceField": "___records___", "isBucketed": False, "scale": "ratio", "params": {"emptyAsNull": True}}


def top(field, label, size, by=None, rank_by=None):
    """The size values of field with the most of column by, or else of the sum of field rank_by.

    Elasticsearch cannot rank by a formula, so a rate is ranked by a plain sum instead.
    """
    params = {"size": size, "orderDirection": "desc", "otherBucket": False, "missingBucket": False,
              "parentFormat": {"id": "terms"}}
    if by:
        params["orderBy"] = {"type": "column", "columnId": by}
    else:
        params["orderBy"] = {"type": "custom"}
        params["orderAgg"] = {**total(rank_by, f"Sum of {rank_by}"), "customLabel": False}
    return {"label": label, "customLabel": True, "dataType": "string", "operationType": "terms", "sourceField": field,
            "isBucketed": True, "scale": "ordinal", "params": params}


def ratio(column_id, label, numerator, denominator):
    """A rate over all the windows in a bucket: sum(numerator) / sum(denominator), as Lens stores a formula."""
    text = f"sum({numerator}) / sum({denominator})"
    parts = {
        f"{column_id}X0": {**total(numerator, f"Part of {label}"), "params": {"emptyAsNull": False}},
        f"{column_id}X1": {**total(denominator, f"Part of {label}"), "params": {"emptyAsNull": False}},
        f"{column_id}X2": {"label": f"Part of {label}", "customLabel": True, "dataType": "number",
                           "operationType": "math", "isBucketed": False, "scale": "ratio",
                           "params": {"tinymathAst": {"type": "function", "name": "divide",
                                                      "args": [f"{column_id}X0", f"{column_id}X1"],
                                                      "location": {"min": 0, "max": len(text)}, "text": text}},
                           "references": [f"{column_id}X0", f"{column_id}X1"]},
    }
    formula = {"label": label, "customLabel": True, "dataType": "number", "operationType": "formula",
               "isBucketed": False, "scale": "ratio", "references": [f"{column_id}X2"],
               "params": {"formula": text, "isFormulaBroken": False, "format": PERCENT}}
    return {column_id: formula, **parts}


def histogram(field, label, bars):
    return {"label": label, "customLabel": True, "dataType": "number", "operationType": "range", "sourceField": field,
            "isBucketed": True, "scale": "interval",
            "params": {"type": "histogram", "ranges": [{"from": 0, "to": 1000, "label": ""}], "maxBars": bars,
                       "includeEmptyRows": True}}


# Lens charts --------------------------------------------------------------------------------------

def lens(title, index, columns, order, visualization_type, visualization):
    attributes = {
        "title": title,
        "visualizationType": visualization_type,
        "state": {
            "datasourceStates": {"formBased": {"layers": {"layer": {
                "columns": columns, "columnOrder": order, "incompleteColumns": {}}}}},
            "visualization": visualization,
            "query": {"query": "", "language": "kuery"},
            "filters": [],
            "internalReferences": [],
            "adHocDataViews": {},
        },
    }
    references = [{"type": "index-pattern", "id": view_id(index), "name": "indexpattern-datasource-layer-layer"}]
    return attributes, references


def xy(series, x, y, legend=True):
    return {"preferredSeriesType": series, "legend": {"isVisible": legend, "position": "bottom"},
            "valueLabels": "hide", "fittingFunction": "None",
            "axisTitlesVisibilitySettings": {"x": False, "yLeft": True, "yRight": True},
            "layers": [{"layerId": "layer", "layerType": "data", "seriesType": series, "xAccessor": x, "accessors": y}]}


def charts():
    """id -> (attributes, references), in the order of the dashboard."""
    found = {}
    # Departed and cancelled add up to the flights of the hour
    columns = {"hour": hourly("window_start"), "departed": total("departures", "Departed"),
               "cancelled": total("cancelled", "Cancelled")}
    found["aero-airport-flights"] = lens(
        "Flights per hour (all airports, or the one picked above)", "aero-airport-windows", columns,
        ["hour", "departed", "cancelled"], "lnsXY", xy("bar_stacked", "hour", ["departed", "cancelled"]))

    columns = {"hour": hourly("window_start"), **ratio("delayed", "Departed 15+ min late", "delayed15", "departures"),
               **ratio("cancel", "Cancelled", "cancelled", "flights")}
    order = ["hour", "delayed", "cancel", "delayedX0", "delayedX1", "delayedX2", "cancelX0", "cancelX1", "cancelX2"]
    found["aero-airport-rates"] = lens(
        "Delay and cancellation rates per hour", "aero-airport-windows", columns, order, "lnsXY",
        xy("line", "hour", ["delayed", "cancel"]))

    columns = {"airport": top("origin", "Airport", 20, "hours"), "hours": count("Alert hours"),
               "flights": total("flights", "Flights in those hours"),
               "worst_delay": highest("delay15_rate", "Highest delay rate", PERCENT),
               "worst_cancel": highest("cancel_rate", "Highest cancellation rate", PERCENT)}
    order = ["airport", "hours", "flights", "worst_delay", "worst_cancel"]
    found["aero-alerts-by-airport"] = lens(
        "Alerts: airport hours far above their usual level", "aero-alerts", columns, order, "lnsDatatable",
        {"layerId": "layer", "layerType": "data", "columns": [{"columnId": c} for c in order],
         "sorting": {"columnId": "hours", "direction": "desc"}})

    columns = {"airline": top("airline", "Airline", 15, rank_by="departures"),
               **ratio("delayed", "Departed 15+ min late", "delayed15", "departures")}
    order = ["airline", "delayed", "delayedX0", "delayedX1", "delayedX2"]
    found["aero-airlines-delay"] = lens(
        "Delay rate of the 15 busiest airlines", "aero-airline-windows", columns, order, "lnsXY",
        xy("bar_horizontal", "airline", ["delayed"], legend=False))

    columns = {"probability": histogram("delay_probability", "Predicted probability of arriving 15+ min late", 20),
               "flights": count("Flights")}
    found["aero-delay-probability"] = lens(
        "Delay model: predicted probabilities of the replayed flights", "aero-delay-predictions", columns,
        ["probability", "flights"], "lnsXY", xy("bar", "probability", ["flights"], legend=False))
    return found


def dashboard(chart_ids):
    layout = [(0, 0, 24, 14), (24, 0, 24, 14), (0, 14, 24, 16), (24, 14, 24, 16), (0, 30, 48, 14)]
    panels, references = [], []
    for i, (chart, (x, y, w, h)) in enumerate(zip(chart_ids, layout), start=1):
        name = f"p{i}"
        panels.append({"type": "lens", "panelIndex": name, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": name},
                       "embeddableConfig": {"enhancements": {}}, "panelRefName": f"panel_{name}"})
        references.append({"type": "lens", "id": chart, "name": f"{name}:panel_{name}"})
    control = {"airport": {"type": "optionsListControl", "order": 0, "grow": False, "width": "medium",
                           "explicitInput": {"id": "airport", "fieldName": "origin", "title": "Airport",
                                             "singleSelect": True, "enhancements": {}}}}
    references.append({"type": "index-pattern", "id": view_id("aero-airport-windows"),
                       "name": "controlGroup_airport:optionsListDataView"})
    attributes = {
        "title": "AERO speed layer",
        "description": "Windows, alerts and delay predictions of k8s/stream-demo.sh. Times are each airport's local clock.",
        "timeRestore": True, "timeFrom": TIME_FROM, "timeTo": TIME_TO,
        "refreshInterval": {"pause": True, "value": 0},
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                                   "syncTooltips": False, "hidePanelTitles": False}),
        "panelsJSON": json.dumps(panels),
        "controlGroupInput": {"chainingSystem": "HIERARCHICAL", "controlStyle": "oneLine",
                              "showApplySelections": False, "panelsJSON": json.dumps(control),
                              "ignoreParentSettingsJSON": json.dumps({"ignoreFilters": False, "ignoreQuery": False,
                                                                      "ignoreTimerange": False,
                                                                      "ignoreValidations": False})},
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                                  "filter": []})},
    }
    return attributes, references


def save(kibana, kind, object_id, attributes, references):
    response = requests.post(f"{kibana}/api/saved_objects/{kind}/{object_id}", params={"overwrite": "true"},
                             headers=HEADERS, json={"attributes": attributes, "references": references}, timeout=60)
    response.raise_for_status()


def main():
    parser = argparse.ArgumentParser(description="Build and export the AERO Kibana dashboard")
    parser.add_argument("--kibana", default="http://localhost:5601")
    parser.add_argument("--output", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "aero.ndjson"))
    args = parser.parse_args()

    for index, (name, time_field) in DATA_VIEWS.items():
        save(args.kibana, "index-pattern", view_id(index), {"title": index, "name": name, "timeFieldName": time_field}, [])
    found = charts()
    for chart, (attributes, references) in found.items():
        save(args.kibana, "lens", chart, attributes, references)
    save(args.kibana, "dashboard", DASHBOARD, *dashboard(list(found)))

    exported = requests.post(f"{args.kibana}/api/saved_objects/_export", headers=HEADERS, timeout=60, json={
        "objects": [{"type": "dashboard", "id": DASHBOARD}], "includeReferencesDeep": True, "excludeExportDetails": True})
    exported.raise_for_status()
    lines = sorted(exported.text.strip().splitlines(), key=lambda line: (json.loads(line)["type"], json.loads(line)["id"]))
    with open(args.output, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lines) + "\n")
    print(f"{len(lines)} saved objects -> {args.output}")


if __name__ == "__main__":
    main()
