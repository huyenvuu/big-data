"""Model versions: a retrained model is used only if it is not worse."""

import csv
import json

import pytest

from ml import registry


def trained(folder, version, auc, validation_year=2023):
    """An output folder of ml.delay_prediction, reduced to what the registry reads."""
    folder.mkdir()
    (folder / "run_info.json").write_text(
        json.dumps({"version": version, "best_model": "Logistic regression", "validation_year": validation_year}),
        encoding="utf-8")
    rows = [("Logistic regression", "validation 2023", auc), ("Logistic regression", "test 2024", auc - 0.01),
            ("Gradient boosted trees", "validation 2023", auc + 0.5)]  # not the chosen model: ignored
    (folder / "metrics.csv").write_text(
        "model,split,roc_auc\n" + "".join(f"{m},{s},{a}\n" for m, s, a in rows), encoding="utf-8")
    (folder / "model").mkdir()
    (folder / "model" / "metadata").write_text("{}", encoding="utf-8")
    (folder / "features").mkdir()
    (folder / "features" / "big.parquet").write_text("x", encoding="utf-8")
    return str(folder)


def history(folder):
    with open(folder / "history.csv", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_versions_are_promoted_only_when_not_worse(tmp_path):
    store = tmp_path / "registry"
    assert registry.current(str(store)) is None

    assert registry.promote(trained(tmp_path / "a", "v1", 0.650), str(store))["promoted"]
    assert registry.promote(trained(tmp_path / "b", "v2", 0.6485), str(store))["promoted"]  # within the tolerance
    worse = registry.promote(trained(tmp_path / "c", "v3", 0.640), str(store))
    assert not worse["promoted"] and "below" in worse["reason"]
    assert registry.current(str(store)) == "v2"
    assert registry.current_path(str(store)) == str(store / "versions" / "v2")

    rows = history(store)
    assert [(r["version"], r["promoted"], r["previous_version"]) for r in rows] == [
        ("v1", "True", ""), ("v2", "True", "v1"), ("v3", "False", "v2")]
    assert float(rows[2]["validation_auc"]) == pytest.approx(0.640)


def test_every_candidate_is_kept_without_its_feature_cache(tmp_path):
    store = tmp_path / "registry"
    registry.promote(trained(tmp_path / "a", "v1", 0.65), str(store))
    registry.promote(trained(tmp_path / "b", "v2", 0.50), str(store))
    for version in ("v1", "v2"):
        assert (store / "versions" / version / "model" / "metadata").is_file()
        assert not (store / "versions" / version / "features").exists()


def test_the_version_in_use_is_not_promoted_again(tmp_path):
    store = tmp_path / "registry"
    folder = trained(tmp_path / "a", "v1", 0.65)
    registry.promote(folder, str(store))
    again = registry.promote(folder, str(store))
    assert (again["promoted"], again["reason"]) == (False, "already in use")


def test_the_scheduled_flow_retrains_and_asks_the_registry(tmp_path, monkeypatch):
    from prefect.logging import disable_run_logger

    from flow import batch_recompute_flow as flow

    ran = []
    monkeypatch.setattr(flow.subprocess, "run", lambda command, check: ran.append(command))
    flow.retrain_model.fn("/out/history", "/out/candidate")
    assert ran[0][1:] == ["-m", "ml.delay_prediction", "--master", "/out/history", "--output", "/out/candidate"]
    with disable_run_logger():  # the task's body, run without a Prefect server
        row = flow.promote_model.fn(trained(tmp_path / "a", "v1", 0.65), str(tmp_path / "registry"))
    assert row["promoted"] and registry.current(str(tmp_path / "registry")) == "v1"

    monkeypatch.setattr("sys.argv", ["flow", "--master", "m", "--speed", "s", "--serving", "v", "--once",
                                     "--retrain-model", "/out/candidate"])
    with pytest.raises(SystemExit):  # a model trained with no registry to judge it is refused
        flow.main()


def test_a_model_without_a_version_is_refused(tmp_path):
    folder = tmp_path / "old"
    trained(folder, "", 0.65)
    with pytest.raises(ValueError, match="no version"):
        registry.promote(str(folder), str(tmp_path / "registry"))
