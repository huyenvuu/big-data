"""Draw the figures of the results chapter that no pipeline step produces.

Usage: python docs/results/make_figures.py   (reads and writes inside docs/results)
"""

import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
BLUE, GREY, GRID = "#257de0", "#c2c2c2", "#e7e7e7"
MIN_FLIGHTS = 500  # smaller probability bins are too noisy to draw


def calibration():
    table = pd.read_csv(os.path.join(HERE, "delay_model", "calibration_test.csv"))
    table = table[table["flights"] >= MIN_FLIGHTS]
    importance = pd.read_csv(os.path.join(HERE, "delay_model", "feature_importance.csv")).head(10)[::-1]

    fig, (left, right) = plt.subplots(1, 2, figsize=(11, 4.4))
    top = 100 * table[["predicted", "observed"]].max().max()
    left.plot([0, top], [0, top], color=GREY, linewidth=1.5, label="Perfect calibration")
    left.plot(100 * table["predicted"], 100 * table["observed"], color=BLUE, linewidth=2, marker="o",
              label="Logistic regression")
    left.set_title("Calibration on 2024", loc="left", fontweight="bold")
    left.set_xlabel("Predicted delay probability (%)")
    left.set_ylabel("Observed delay rate (%)")
    left.legend(frameon=False, loc="upper left")
    left.grid(True, color=GRID)

    right.barh(importance["feature"], importance["importance"], color=BLUE)
    right.set_title("Inputs used most by the boosted trees", loc="left", fontweight="bold")
    right.set_xlabel("Importance")
    right.grid(True, axis="x", color=GRID)

    for ax in (left, right):
        ax.set_axisbelow(True)
        ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(os.path.join(HERE, "figures", "delay_model.png"), dpi=180)
    plt.close(fig)


if __name__ == "__main__":
    calibration()
