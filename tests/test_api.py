"""Testes ponta a ponta com os dados sintéticos: o semáforo acende onde o drift foi injetado."""

import os

import pandas as pd
import pytest

from drift_monitor import monitor_safras, monitor_snapshots
from drift_monitor.synthetic import make_credit_data

FEATURES = ["score_bureau", "qtd_consultas", "idade"]
BINNED = {"renda": "renda_bin"}
THRESHOLDS = {"default": {"ids_lost_pct": (0.01, 0.05), "bin_mean_pct": (0.05, 0.10)}}


@pytest.fixture(scope="module")
def data(spark):
    return make_credit_data(spark, n_safras=10, n_snapshots=3, n_per_safra=1500).cache()


@pytest.fixture(scope="module")
def snapshots_result(data, tmp_path_factory):
    return monitor_snapshots(
        data, "teste_fotos", "safra", "dt_foto", FEATURES, binned=BINNED, categorical=["uf"],
        id_col="cpf_hash", thresholds=THRESHOLDS, output_dir=str(tmp_path_factory.mktemp("out")),
    )


def _colors(semaforo, snapshot, feature, kind):
    rows = semaforo[(semaforo["snapshot"] == snapshot) & (semaforo["feature"] == feature)
                    & (semaforo["feature_kind"] == kind)]
    assert len(rows) == 10
    return set(rows["cor"])


def test_snapshots_flag_exactly_the_injected_changes(snapshots_result):
    s = snapshots_result.semaforo
    assert _colors(s, "2025-01-05", "score_bureau", "numeric") == {"sem_referencia"}
    for feature, kind in [("score_bureau", "numeric"), ("qtd_consultas", "numeric"), ("renda", "numeric"),
                          ("renda", "binned"), ("uf", "categorical"), ("idade", "numeric")]:
        assert _colors(s, "2025-02-05", feature, kind) == {"verde"}, feature
    assert _colors(s, "2025-03-05", "qtd_consultas", "numeric") == {"vermelho"}
    assert _colors(s, "2025-03-05", "renda", "binned") == {"vermelho"}
    assert _colors(s, "2025-03-05", "renda", "numeric") == {"verde"}
    assert _colors(s, "2025-03-05", "score_bureau", "numeric") == {"verde"}
    assert _colors(s, "2025-03-05", "cpf_hash", "id") == {"amarelo"}


def test_binned_pair_detects_depara_change(snapshots_result):
    s = snapshots_result.semaforo
    binned = s[(s["snapshot"] == "2025-03-05") & (s["feature_kind"] == "binned")]
    assert (binned["bin_col"] == "renda_bin").all()
    assert (binned["bin_mean_pct"] > 0.10).all()


def test_report_folder_has_no_sensitive_data(snapshots_result, data):
    folder = snapshots_result.report_path
    assert sorted(os.listdir(folder)) == ["metrics.csv", "report.html", "semaforo.csv"]
    html = open(os.path.join(folder, "report.html"), encoding="utf-8").read()
    some_ids = [r["cpf_hash"] for r in data.select("cpf_hash").limit(50).collect()]
    assert not any(i in html for i in some_ids)
    assert "nome_cliente" not in html and "Cliente 1" not in html
    csv = pd.read_csv(os.path.join(folder, "metrics.csv"))
    assert not csv["metric"].isin(["min", "max"]).any()


def test_safras_mode_flags_the_shift(data):
    one_photo = data.where("dt_foto = '2025-01-05'")
    result = monitor_safras(one_photo, "teste_safras", "safra", ["score_bureau"], categorical=["uf"])
    s = result.semaforo.set_index(["safra", "feature"])
    assert s.loc[("2024-08", "score_bureau"), "cor"] == "vermelho"
    assert s.loc[("2024-09", "score_bureau"), "cor"] == "verde"
    assert s.loc[("2024-06", "uf"), "cor"] in {"amarelo", "vermelho"}
    assert s.loc[("2024-07", "uf"), "cor"] == "verde"


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"features": ["nao_existe"]}, "inexistentes"),
        ({"features": ["renda"], "sensitive_cols": ["renda"]}, "sensíveis"),
        ({"features": ["renda"], "reference": "2099-01"}, "não existe"),
        ({"categorical": ["renda"]}, "30 categorias"),
        ({"features": ["renda"], "output_catalog": "risco"}, "juntos"),
        ({"features": ["renda"], "monitor_name": "../x"}, "monitor_name"),
    ],
)
def test_validation_errors(data, kwargs, message):
    params = {"monitor_name": "teste", **kwargs}
    with pytest.raises(ValueError, match=message):
        monitor_safras(data, safra_col="safra", **params)


def test_sensitive_column_by_default_rule(spark):
    df = spark.createDataFrame([("2024-01", "123", 1.0)], "safra string, nr_cpf_raiz string, renda double")
    with pytest.raises(ValueError, match="sensíveis"):
        monitor_safras(df, "teste", "safra", ["nr_cpf_raiz"])


def test_tables_simulated_as_parquet(data, tmp_path):
    from drift_monitor import add_observation
    from drift_monitor.storage import read_table, table_names

    tables = {"output_catalog": "risco", "output_schema": "monitoring", "table_prefix": "teste",
              "local_tables_dir": str(tmp_path)}
    names = table_names("risco", "monitoring", "teste")
    add_observation("Troca de fornecedor.", "teste", "teste_parquet", feature="score_bureau", **tables)

    one_photo = data.where("dt_foto = '2025-01-05'")
    first = monitor_safras(one_photo, "teste_parquet", "safra", ["score_bureau"], id_col="cpf_hash",
                           output_dir=str(tmp_path / "out"), **tables)
    monitor_safras(one_photo, "teste_parquet", "safra", ["score_bureau"], **tables)

    assert sorted(os.listdir(tmp_path)) == sorted(list(names.values()) + ["out"])
    runs = read_table(data.sparkSession, "runs", names, str(tmp_path))
    assert runs.count() == 2
    semaforo = read_table(data.sparkSession, "semaforo", names, str(tmp_path))
    assert semaforo.where(f"run_id = '{first.run_id}'").count() == len(first.semaforo)
    metrics = read_table(data.sparkSession, "metrics", names, str(tmp_path))
    assert metrics.where("feature = 'cpf_hash' and metric != 'dup_ids'").count() == 0
    html = open(os.path.join(first.report_path, "report.html"), encoding="utf-8").read()
    assert "Troca de fornecedor." in html


def test_output_tables_send_table_to_other_schema(data, tmp_path):
    from drift_monitor import add_observation

    tables = {"output_catalog": "risco", "output_schema": "monitoring", "table_prefix": "teste",
              "output_tables": {"observations": "risco.governanca.drift_obs"}, "local_tables_dir": str(tmp_path)}
    add_observation("Evento no outro esquema.", "teste", "outro_esquema", feature="idade", **tables)
    result = monitor_safras(data.where("dt_foto = '2025-01-05'"), "outro_esquema", "safra", ["idade"],
                            output_dir=str(tmp_path / "out"), **tables)

    assert "risco.governanca.drift_obs" in os.listdir(tmp_path)
    assert "risco.monitoring.teste_observations" not in os.listdir(tmp_path)
    html = open(os.path.join(result.report_path, "report.html"), encoding="utf-8").read()
    assert "Evento no outro esquema." in html


def test_local_tables_dir_requires_table_names(data, tmp_path):
    with pytest.raises(ValueError, match="local_tables_dir"):
        monitor_safras(data, "teste", "safra", ["renda"], local_tables_dir=str(tmp_path))


def test_report_without_plotly_still_has_html(data, tmp_path, monkeypatch):
    import drift_monitor.report as report

    monkeypatch.setattr(report, "PLOTLY_AVAILABLE", False)
    result = monitor_safras(data.where("dt_foto = '2025-01-05'"), "sem_plotly", "safra", ["score_bureau"],
                            output_dir=str(tmp_path))
    html = open(os.path.join(result.report_path, "report.html"), encoding="utf-8").read()
    assert "Gráficos indisponíveis" in html
    assert "Semáforo por feature e safra" in html and "Plotly.newPlot" not in html


def test_report_escapes_user_text(data, tmp_path):
    from drift_monitor import add_observation

    tables = {"output_catalog": "t", "output_schema": "s", "table_prefix": "esc", "local_tables_dir": str(tmp_path)}
    add_observation("<script>alert(1)</script>", "teste", "escape", feature="idade", **tables)
    result = monitor_safras(data.where("dt_foto = '2025-01-05'"), "escape", "safra", ["idade"],
                            output_dir=str(tmp_path / "out"), **tables)
    html = open(os.path.join(result.report_path, "report.html"), encoding="utf-8").read()
    assert "<script>alert(1)</script>" not in html and "&lt;script&gt;alert(1)" in html
