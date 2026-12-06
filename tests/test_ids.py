"""Monitoramento de ids: saídas com e sem justificativa (mudança de estado) e privacidade."""

import os

import pandas as pd
import pytest

from drift_monitor import monitor_safras
from drift_monitor.synthetic import PANEL_UNJUSTIFIED_MONTH, make_panel_data

UNJUSTIFIED_SAFRA = f"2024-{PANEL_UNJUSTIFIED_MONTH + 1:02d}"


@pytest.fixture(scope="module")
def panel(spark):
    return make_panel_data(spark, n_months=12, n_ids=3000).cache()


@pytest.fixture(scope="module")
def result(panel, tmp_path_factory):
    out = tmp_path_factory.mktemp("ids")
    return monitor_safras(
        panel, "teste_ids", "mes_ref", ["valor"], categorical=["canal"],
        id_col="id_entidade", state_cols=["estado"],
        thresholds={"default": {"ids_lost_unjustified_pct": (0.01, 0.02)}},
        output_dir=str(out),
        output_catalog="t", output_schema="s", table_prefix="ids", local_tables_dir=str(out / "tables"),
    )


def _ids(result) -> pd.DataFrame:
    s = result.semaforo
    return s[(s["feature_kind"] == "id") & s["reference_value"].notna()].set_index("safra")


def test_unjustified_exits_flag_only_the_injected_month(result):
    ids = _ids(result)
    assert ids.loc[UNJUSTIFIED_SAFRA, "cor"] == "vermelho"
    assert ids.loc[UNJUSTIFIED_SAFRA, "ids_lost_unjustified_pct"] == pytest.approx(0.03, abs=0.01)
    others = ids.drop(index=UNJUSTIFIED_SAFRA)
    assert set(others["cor"]) == {"verde"}
    assert (others["ids_lost_unjustified_pct"] == 0).all()


def test_exits_after_state_change_are_justified(result):
    ids = _ids(result)
    assert ids["ids_lost_justified_pct"].sum() == pytest.approx(0.05, abs=0.02)
    lost = ids["ids_lost_pct"]
    explained = ids["ids_lost_justified_pct"] + ids["ids_lost_unjustified_pct"]
    assert (lost - explained).abs().max() < 1e-12


def test_ids_and_states_never_leave_spark(panel, result):
    some_ids = [r["id_entidade"] for r in panel.select("id_entidade").distinct().limit(50).collect()]
    folder = result.report_path
    texts = [open(os.path.join(folder, f), encoding="utf-8").read() for f in os.listdir(folder)]
    for text in texts:
        assert not any(i in text for i in some_ids)
    assert "Ids que sumiram e surgiram" in texts[sorted(os.listdir(folder)).index("report.html")]
    tables = os.path.join(os.path.dirname(folder), "..", "tables")
    spark = panel.sparkSession
    for name in os.listdir(tables):
        df = spark.read.parquet(os.path.join(tables, name))
        values = {str(v) for row in df.collect() for v in row}
        assert not values & set(some_ids), name


@pytest.mark.parametrize("kwargs, message", [
    ({"features": ["valor"], "state_cols": ["estado"]}, "exige id_col"),
    ({"features": ["valor", "id_entidade"], "id_col": "id_entidade"}, "não pode ser feature"),
    ({"features": ["valor"], "categorical": ["estado"], "id_col": "id_entidade", "state_cols": ["estado"]},
     "não pode ser feature"),
])
def test_id_and_state_columns_cannot_be_exposed(panel, kwargs, message):
    with pytest.raises(ValueError, match=message):
        monitor_safras(panel, "teste_ids", "mes_ref", **kwargs)


def test_sensitive_id_column_is_allowed_only_as_id(spark):
    df = spark.createDataFrame(
        [(m, f"{i:011d}", 1.0) for m in ["2024-01", "2024-02"] for i in range(30)],
        "mes string, nr_cpf string, valor double",
    )
    result = monitor_safras(df, "teste_cpf", "mes", ["valor"], id_col="nr_cpf")
    assert result.semaforo["ids_lost_pct"].dropna().tolist() == [0.0]
    with pytest.raises(ValueError, match="sensíveis"):
        monitor_safras(df, "teste_cpf", "mes", ["valor", "nr_cpf"])
