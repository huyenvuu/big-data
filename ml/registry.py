"""Versions of the delay model, and which one is in use.

  <registry>/versions/<version>/  an output folder of ml.delay_prediction, without its features/ cache
  <registry>/current              the version in use, as one line of text
  <registry>/history.csv          every attempt: when, which version, its validation ROC AUC, the version
                                  in use before, whether it was promoted, and why

A newly trained model replaces the one in use only if its validation ROC AUC is not lower by more than
TOLERANCE, so a retraining that came out worse does not reach the stream or the dashboard. Every
candidate is kept, promoted or not, so a version can be inspected or put back by hand.

Usage:
  python -m ml.registry promote --candidate /out/delay_model --registry /out/model_registry
  python -m ml.registry current --registry /out/model_registry    prints the folder of the version in use
"""

import argparse
import csv
import datetime as dt
import json
import os
import shutil

TOLERANCE = 0.002
HISTORY_COLUMNS = ["time", "version", "validation_year", "validation_auc", "previous_version", "previous_auc",
                   "promoted", "reason"]


def run_info(folder):
    with open(os.path.join(folder, "run_info.json"), encoding="utf-8") as f:
        return json.load(f)


def validation_auc(folder):
    """ROC AUC of the folder's chosen model on its validation year."""
    info = run_info(folder)
    with open(os.path.join(folder, "metrics.csv"), encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["model"] == info["best_model"] and row["split"].startswith("validation"):
                return float(row["roc_auc"])
    raise ValueError(f"{folder}/metrics.csv has no validation row for {info['best_model']}")


def current(registry):
    """The version in use, or None."""
    path = os.path.join(registry, "current")
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        return f.read().strip() or None


def current_path(registry):
    version = current(registry)
    return os.path.join(registry, "versions", version) if version else None


def promote(candidate, registry, tolerance=TOLERANCE):
    """Keep the candidate and make it the version in use if it is not worse. Returns its history row."""
    info = run_info(candidate)
    version = info.get("version")
    if not version:
        raise ValueError(f"{candidate}/run_info.json has no version; train it again with ml.delay_prediction")
    auc = validation_auc(candidate)
    previous = current(registry)
    previous_auc = validation_auc(current_path(registry)) if previous else None

    if previous == version:
        promoted, reason = False, "already in use"
    elif previous is None:
        promoted, reason = True, "first version"
    elif auc >= previous_auc - tolerance:
        promoted, reason = True, f"validation AUC {auc:.4f}, in use {previous_auc:.4f}"
    else:
        promoted, reason = False, f"validation AUC {auc:.4f} is more than {tolerance} below {previous_auc:.4f}"
    if previous and promoted and run_info(current_path(registry)).get("validation_year") != info.get("validation_year"):
        reason += " (different validation years)"

    kept = os.path.join(registry, "versions", version)
    if not os.path.exists(kept):
        shutil.copytree(candidate, kept, ignore=shutil.ignore_patterns("features"))
    if promoted:
        os.makedirs(registry, exist_ok=True)
        with open(os.path.join(registry, "current.tmp"), "w", encoding="utf-8") as f:
            f.write(version + "\n")
        os.replace(os.path.join(registry, "current.tmp"), os.path.join(registry, "current"))

    row = {
        "time": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "version": version,
        "validation_year": info.get("validation_year"),
        "validation_auc": auc,
        "previous_version": previous or "",
        "previous_auc": "" if previous_auc is None else previous_auc,
        "promoted": promoted,
        "reason": reason,
    }
    history = os.path.join(registry, "history.csv")
    new = not os.path.exists(history)
    with open(history, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, HISTORY_COLUMNS)
        if new:
            writer.writeheader()
        writer.writerow(row)
    return row


def main():
    parser = argparse.ArgumentParser(description="Versions of the delay model")
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("promote", help="Keep a trained model and use it if it is not worse")
    add.add_argument("--candidate", required=True, help="Output folder of ml.delay_prediction")
    add.add_argument("--registry", required=True)
    add.add_argument("--tolerance", type=float, default=TOLERANCE)
    show = commands.add_parser("current", help="Print the folder of the version in use")
    show.add_argument("--registry", required=True)
    args = parser.parse_args()

    if args.command == "promote":
        row = promote(args.candidate, args.registry, args.tolerance)
        print(("Promoted " if row["promoted"] else "Kept, not promoted: ") + f"{row['version']} ({row['reason']})")
    else:
        path = current_path(args.registry)
        if not path:
            raise SystemExit(f"{args.registry} has no version in use")
        print(path)


if __name__ == "__main__":
    main()
