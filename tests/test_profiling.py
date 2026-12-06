import pytest

from drift_monitor.profiling import decile_edges, profile
from drift_monitor.synthetic import make_credit_data


@pytest.fixture(scope="module")
def small_df(spark):
    rows = [
        # safra, snapshot, id, renda, renda_bin, uf, constante
        ("2024-01", None, "a", 1000.0, "f1", "SP", 5.0),
        ("2024-01", None, "b", 2000.0, "f1", "SP", 5.0),
        ("2024-01", None, "c", 3000.0, "f2", "MG", 5.0),
        ("2024-01", None, "c", None, None, None, 5.0),
        ("2024-02", None, "d", 4000.0, "f2", "SP", 5.0),
    ]
    schema = "safra string, snapshot string, id string, renda double, renda_bin string, uf string, constante double"
    return spark.createDataFrame(rows, schema)


@pytest.fixture(scope="module")
def result(small_df):
    edges = decile_edges(small_df, ["renda", "constante"], "safra")
    return profile(small_df, ["renda", "constante"], {"renda": "renda_bin"}, ["uf"], "id", edges)


def _value(result, **filters):
    rows = result
    for column, value in filters.items():
        rows = rows[rows[column].isna()] if value is None else rows[rows[column] == value]
    assert len(rows) == 1, filters
    return rows["value"].iloc[0]


def test_numeric_stats(result):
    assert _value(result, safra="2024-01", feature="renda", bin=None, metric="n") == 4
    assert _value(result, safra="2024-01", feature="renda", bin=None, metric="null_pct") == pytest.approx(0.25)
    assert _value(result, safra="2024-01", feature="renda", bin=None, metric="mean") == pytest.approx(2000.0)


def test_shares_sum_to_one(result):
    shares = result[(result["metric"] == "share") & (result["safra"] == "2024-01")]
    totals = shares.groupby(["feature", "feature_kind"])["value"].sum()
    assert totals.to_numpy() == pytest.approx([1.0] * len(totals))


def test_binned_mean_raw_in_bin(result):
    value = _value(result, safra="2024-01", feature_kind="binned", bin="f1", metric="mean_raw_in_bin")
    assert value == pytest.approx(1500.0)
    assert _value(result, safra="2024-01", feature_kind="binned", bin="f1", metric="n") == 2


def test_binned_rows_carry_the_pair(result):
    binned = result[result["feature_kind"] == "binned"]
    assert set(binned["feature"]) == {"renda"}
    assert set(binned["bin_col"]) == {"renda_bin"}


def test_duplicated_ids_only_counts(result):
    assert _value(result, safra="2024-01", feature_kind="id", metric="dup_ids") == 1
    assert not result["bin"].isin(["a", "b", "c", "d"]).any()


def test_constant_feature_does_not_break(result):
    shares = result[(result["feature"] == "constante") & (result["metric"] == "share")]
    assert shares["value"].sum() == pytest.approx(2.0)  # duas safras, 100% em cada


def test_synthetic_data_shape(spark):
    df = make_credit_data(spark, n_safras=3, n_snapshots=2, n_per_safra=100)
    assert df.select("dt_foto").distinct().count() == 2
    assert df.select("safra").distinct().count() == 3
