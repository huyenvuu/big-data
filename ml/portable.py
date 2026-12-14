"""The delay model without Spark: logistic regression coefficients and lookup tables, scored with pandas.

ml.delay_prediction exports the folder (<model output>/portable); the dashboard scores one flight with it,
so it needs neither Java nor Spark. The folder holds:

  model.json            intercept, coefficients and the decision threshold
  history/<feature>.csv delay rate of each group (columns: the group's keys, then rate)
  routes.csv            Origin, Dest, Distance, CRSElapsedTime
  origin_hour.csv       Origin, dep_hour, departures (scheduled departures in that hour on an average day)
  dest_hour.csv         Dest, arr_hour, arrivals

model.json:
  {"model": "Logistic regression", "version": "...", "threshold": 0.2, "intercept": -1.3,
   "history_years": [2023, 2025], "overall_rate": 0.21,
   "categorical": {"Month": {"1": 0.02, ...}, "DayOfWeek": {...}, "dep_hour": {...}, "arr_hour": {...}},
   "numeric": {"Distance": {"coef": 0.1, "scale": 590.0}, ...}}

A categorical value without a coefficient adds nothing; a numeric input adds coef * value / scale,
as StandardScaler(withMean=False) does before the regression.
"""

import datetime as dt
import json
import math
import os

import pandas as pd

# feature name -> columns that define the historical group, as in ml.delay_prediction.HISTORY_KEYS
HISTORY_KEYS = {
    "airline_rate": ["Reporting_Airline"],
    "origin_rate": ["Origin"],
    "dest_rate": ["Dest"],
    "origin_hour_rate": ["Origin", "dep_hour"],
    "dest_hour_rate": ["Dest", "arr_hour"],
    "route_rate": ["Origin", "Dest"],
    "airline_origin_rate": ["Reporting_Airline", "Origin"],
    "flight_rate": ["Reporting_Airline", "Flight_Number_Reporting_Airline", "Origin", "Dest"],
}


class PortableModel:
    def __init__(self, folder):
        with open(os.path.join(folder, "model.json"), encoding="utf-8") as f:
            self.spec = json.load(f)
        self.history = {}
        for name, keys in HISTORY_KEYS.items():
            table = pd.read_csv(os.path.join(folder, "history", f"{name}.csv"), dtype={k: str for k in keys})
            self.history[name] = {tuple(row[:-1]): row[-1] for row in table[keys + ["rate"]].itertuples(index=False)}
        routes = pd.read_csv(os.path.join(folder, "routes.csv"))
        self.routes = {(r.Origin, r.Dest): (r.Distance, r.CRSElapsedTime) for r in routes.itertuples(index=False)}
        origin_hour = pd.read_csv(os.path.join(folder, "origin_hour.csv"))
        self.origin_hour = {(r.Origin, int(r.dep_hour)): r.departures for r in origin_hour.itertuples(index=False)}
        dest_hour = pd.read_csv(os.path.join(folder, "dest_hour.csv"))
        self.dest_hour = {(r.Dest, int(r.arr_hour)): r.arrivals for r in dest_hour.itertuples(index=False)}

    @property
    def threshold(self):
        return self.spec["threshold"]

    def features(self, airline, flight_number, origin, dest, flight_date: dt.date, dep_hhmm: int, arr_hhmm: int):
        """The model's inputs for one scheduled flight; times are local clock readings such as 1435."""
        dep_hour, arr_hour = dep_hhmm // 100 % 24, arr_hhmm // 100 % 24
        distance, elapsed = self.routes.get((origin, dest), (0.0, 0.0))
        values = {
            "Month": flight_date.month,
            "DayOfWeek": flight_date.isoweekday(),  # BTS: 1 is Monday
            "dep_hour": dep_hour,
            "arr_hour": arr_hour,
            "Distance": distance,
            "CRSElapsedTime": elapsed,
            "origin_hour_departures": self.origin_hour.get((origin, dep_hour), 0.0),
            "dest_hour_arrivals": self.dest_hour.get((dest, arr_hour), 0.0),
        }
        group = {"Reporting_Airline": airline, "Flight_Number_Reporting_Airline": str(flight_number),
                 "Origin": origin, "Dest": dest, "dep_hour": str(dep_hour), "arr_hour": str(arr_hour)}
        for name, keys in HISTORY_KEYS.items():
            values[name] = self.history[name].get(tuple(group[k] for k in keys), self.spec["overall_rate"])
        return values

    def probability(self, values):
        z = self.spec["intercept"]
        for column, coefficients in self.spec["categorical"].items():
            z += coefficients.get(str(int(values[column])), 0.0)
        for column, term in self.spec["numeric"].items():
            z += term["coef"] * values[column] / term["scale"] if term["scale"] else 0.0
        return 1.0 / (1.0 + math.exp(-z))

    def predict(self, airline, flight_number, origin, dest, flight_date, dep_hhmm, arr_hhmm):
        values = self.features(airline, flight_number, origin, dest, flight_date, dep_hhmm, arr_hhmm)
        p = self.probability(values)
        return {"probability": p, "delayed": p >= self.threshold, "inputs": values}


def load(folder):
    return PortableModel(folder)
