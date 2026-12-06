import math

import pandas as pd
import pytest
from pyspark.sql import functions as F

from drift_monitor.comparison import compare, id_churn, psi, reference_map


def _points(pairs):
    return pd.DataFrame(pairs, columns=["safra", "snapshot"])


def test_reference_previous_by_safra():
    refs = reference_map(_points([("2024-01", None), ("2024-02", None), ("2024-03", None)]), "safra", "previous")
    assert pd.isna(refs["ref_safra"].iloc[0])
    assert list(refs["ref_safra"].iloc[1:]) == ["2024-01", "2024-02"]


def test_reference_first_by_snapshot_within_safra():
    points = _points([("2024-01", "f1"), ("2024-01", "f2"), ("2024-01", "f3"), ("2024-02", "f2"), ("2024-02", "f3")])
    refs = reference_map(points, "snapshot", "first").set_index(["safra", "snapshot"])
    assert refs.loc[("2024-01", "f3"), "ref_snapshot"] == "f1"
    assert refs.loc[("2024-02", "f3"), "ref_snapshot"] == "f2"
    assert refs.loc[("2024-01", "f3"), "ref_safra"] == "2024-01"


def test_reference_value_missing_in_safra_has_no_reference():
    points = _points([("2024-01", "f1"), ("2024-01", "f2"), ("2024-02", "f2")])
    refs = reference_map(points, "snapshot", "f1").set_index(["safra", "snapshot"])
    assert refs.loc[("2024-01", "f2"), "ref_snapshot"] == "f1"
    assert pd.isna(refs.loc[("2024-02", "f2"), "ref_snapshot"])


def test_psi_identical_is_zero_and_known_value():
    assert psi({"a": 0.5, "b": 0.5}, {"a": 0.5, "b": 0.5}) == 0
    expected = (0.6 - 0.5) * math.log(0.6 / 0.5) + (0.4 - 0.5) * math.log(0.4 / 0.5)
    assert psi({"a": 0.5, "b": 0.5}, {"a": 0.6, "b": 0.4}) == pytest.approx(expected)


def test_psi_with_missing_bin_is_finite():
    assert math.isfinite(psi({"a": 1.0}, {"b": 1.0}))


def _metric(safra, feature, kind, bin_, metric, value):
    return {"safra": safra, "snapshot": None, "feature": feature, "bin_col": "renda_bin" if kind == "binned" else None,
            "feature_kind": kind, "bin": bin_, "metric": metric, "value": value, "n_group": 100}


def test_compare_numeric_and_binned():
    metrics = pd.DataFrame([
        _metric("2024-01", "renda", "numeric", None, "mean", 100.0),
        _metric("2024-02", "renda", "numeric", None, "mean", 110.0),
        _metric("2024-01", "renda", "numeric", None, "null_pct", 0.01),
        _metric("2024-02", "renda", "numeric", None, "null_pct", 0.03),
        _metric("2024-01", "renda", "numeric", "d01", "share", 1.0),
        _metric("2024-02", "renda", "numeric", "d01", "share", 1.0),
        _metric("2024-01", "renda", "binned", "f1", "share", 1.0),
        _metric("2024-02", "renda", "binned", "f1", "share", 1.0),
        _metric("2024-01", "renda", "binned", "f1", "mean_raw_in_bin", 1000.0),
        _metric("2024-02", "renda", "binned", "f1", "mean_raw_in_bin", 1200.0),
        _metric("2024-01", "zero", "numeric", None, "mean", 0.0),
        _metric("2024-02", "zero", "numeric", None, "mean", 5.0),
    ])
    refs = reference_map(_points([("2024-01", None), ("2024-02", None)]), "safra", "previous")
    result = compare(metrics, refs).set_index(["safra", "feature", "feature_kind"])

    numeric = result.loc[("2024-02", "renda", "numeric")]
    assert numeric["reference_value"] == "2024-01"
    assert numeric["mean_pct"] == pytest.approx(0.10)
    assert numeric["null_pp"] == pytest.approx(2.0)
    assert numeric["psi"] == pytest.approx(0.0)
    assert result.loc[("2024-02", "renda", "binned"), "bin_mean_pct"] == pytest.approx(0.20)
    assert pd.isna(result.loc[("2024-02", "zero", "numeric"), "mean_pct"])
    assert pd.isna(result.loc[("2024-01", "renda", "numeric"), "reference_value"])


def test_id_churn_only_returns_rates(spark):
    df = spark.createDataFrame(
        [("2024-01", "f1", "a"), ("2024-01", "f1", "b"), ("2024-01", "f2", "a"), ("2024-01", "f2", "c")],
        "safra string, snapshot string, cpf string",
    )
    refs = reference_map(_points([("2024-01", "f1"), ("2024-01", "f2")]), "snapshot", "previous")
    churn = id_churn(spark, df, "cpf", refs, "snapshot")
    assert list(churn.columns) == ["safra", "snapshot", "ids_lost_pct", "ids_new_pct",
                                   "ids_lost_justified_pct", "ids_lost_unjustified_pct"]
    assert churn.iloc[0]["ids_lost_pct"] == pytest.approx(0.5)
    assert churn.iloc[0]["ids_new_pct"] == pytest.approx(0.5)
    assert churn.iloc[0]["ids_lost_justified_pct"] is None


def test_id_churn_state_change_justifies_exit_in_safras_mode(spark):
    rows = [("2024-01", "a", 1), ("2024-01", "b", 1), ("2024-02", "a", 9), ("2024-02", "b", 1), ("2024-03", "c", 1)]
    df = spark.createDataFrame(rows, "safra string, cpf string, estado int").withColumn("snapshot", F.lit(None).cast("string"))
    refs = reference_map(_points([("2024-01", None), ("2024-02", None), ("2024-03", None)]), "safra", "previous")
    churn = id_churn(spark, df, "cpf", refs, "safra", ["estado"]).set_index("safra")
    assert churn.loc["2024-03", "ids_lost_pct"] == pytest.approx(1.0)
    assert churn.loc["2024-03", "ids_lost_justified_pct"] == pytest.approx(0.5)  # "a": estado 1 -> 9
    assert churn.loc["2024-03", "ids_lost_unjustified_pct"] == pytest.approx(0.5)  # "b": sem mudança
    assert churn.loc["2024-02", "ids_lost_pct"] == 0
    assert churn["snapshot"].isna().all()
