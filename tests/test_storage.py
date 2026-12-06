import pandas as pd
import pytest

from drift_monitor.storage import create_table_sql, shareable_metrics, suppress, table_names


def test_table_names_follow_catalog_schema_prefix():
    names = table_names("risco", "monitoring", "fs_pf")
    assert names["semaforo"] == "risco.monitoring.fs_pf_semaforo"
    assert set(names) == {"runs", "metrics", "semaforo", "observations"}


def test_table_names_all_or_nothing():
    assert table_names(None, None, None) is None
    with pytest.raises(ValueError, match="juntos"):
        table_names("risco", None, "fs_pf")


def test_output_tables_override_single_table():
    names = table_names("risco", "monitoring", "fs_pf", {"observations": "risco.governanca.drift_obs"})
    assert names["observations"] == "risco.governanca.drift_obs"
    assert names["runs"] == "risco.monitoring.fs_pf_runs"


def test_output_tables_alone_must_cover_all_tables():
    full = {t: f"c.s{i}.{t}" for i, t in enumerate(["runs", "metrics", "semaforo", "observations"])}
    assert table_names(None, None, None, full) == full
    with pytest.raises(ValueError, match="sem"):
        table_names(None, None, None, {"runs": "c.s.runs"})


@pytest.mark.parametrize("bad", [{"outra": "c.s.t"}, {"runs": "s.t"}, {"runs": "c.s.T;drop"}])
def test_output_tables_reject_invalid(bad):
    with pytest.raises(ValueError, match="output_tables"):
        table_names("risco", "monitoring", "fs_pf", bad)


@pytest.mark.parametrize("bad", ["Risco", "risco;drop", "ris co", "risco.x"])
def test_table_names_reject_invalid_identifiers(bad):
    with pytest.raises(ValueError, match="inválido"):
        table_names(bad, "monitoring", "fs_pf")


def test_create_table_sql_is_real_delta_table():
    sql = create_table_sql("semaforo", "risco.monitoring.fs_pf_semaforo")
    assert sql.startswith("CREATE TABLE IF NOT EXISTS risco.monitoring.fs_pf_semaforo")
    assert "USING DELTA" in sql and "TEMP" not in sql.upper()


def test_suppress_and_shareable_metrics():
    metrics = pd.DataFrame({
        "metric": ["n", "n", "min", "bin_edge"],
        "value": [5.0, 50.0, 1.0, 3.0],
        "n_group": [5, 50, 50, None],
    })
    result = suppress(metrics, 20)
    assert list(result["suppressed"]) == [True, False, False, False]
    assert pd.isna(result.loc[0, "value"])
    assert "min" not in set(shareable_metrics(result)["metric"])
    assert "n_group" not in shareable_metrics(result).columns
