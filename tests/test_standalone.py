"""O arquivo copiar-e-colar (``dist/``) precisa estar atualizado e funcionar sozinho."""

import os
import runpy
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STANDALONE = os.path.join(ROOT, "dist", "drift_monitor_standalone.py")
sys.path.insert(0, os.path.join(ROOT, "scripts"))

from build_standalone import build  # noqa: E402


def test_standalone_file_is_up_to_date():
    with open(STANDALONE, encoding="utf-8") as file:
        assert file.read() == build(), "Rode scripts/build_standalone.py e versione dist/."


@pytest.fixture(scope="module")
def standalone(spark):
    """Executa o arquivo como se tivesse sido colado num notebook (namespace isolado)."""
    return runpy.run_path(STANDALONE)


def test_standalone_runs_without_the_package(standalone, spark, tmp_path):
    assert "drift_monitor" not in {name.split(".")[0] for name in standalone.get("__builtins__", {})}
    data = standalone["make_credit_data"](spark, n_safras=3, n_snapshots=2, n_per_safra=300)
    result = standalone["monitor_snapshots"](
        data, "colar", "safra", "dt_foto", ["score_bureau"], binned={"renda": "renda_bin"},
        output_catalog="t", output_schema="s", table_prefix="p", local_tables_dir=str(tmp_path / "tables"),
        output_dir=str(tmp_path / "out"),
    )
    assert os.path.exists(os.path.join(result.report_path, "report.html"))
    assert set(result.semaforo["cor"]) >= {"sem_referencia"}
