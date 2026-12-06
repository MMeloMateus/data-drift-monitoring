"""Gera localmente o relatório de demonstração (sem Databricks e sem tabelas Delta).

Uso, a partir da raiz do repositório::

    .venv/Scripts/python.exe examples/run_local_demo.py

Os relatórios são gravados em ``examples/output/`` e as quatro tabelas, simuladas em
Parquet, em ``examples/output/tables/`` (ambos ignorados pelo git).
"""

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from pyspark.sql import SparkSession  # noqa: E402

from drift_monitor import monitor_safras, monitor_snapshots  # noqa: E402
from drift_monitor.synthetic import make_credit_data, make_panel_data  # noqa: E402

OUTPUT = os.path.join(ROOT, "examples", "output")
TABLES = {"output_catalog": "demo", "output_schema": "monitoring", "table_prefix": "drift",
          "local_tables_dir": os.path.join(OUTPUT, "tables")}


def main() -> None:
    """Executa os dois modos e o monitoramento de ids sobre bases sintéticas."""
    spark = SparkSession.builder.master("local[*]").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    base = make_credit_data(spark, n_safras=12, n_snapshots=3, n_per_safra=3000).cache()

    snapshots = monitor_snapshots(
        base, "demo_fotos", "safra", "dt_foto", ["score_bureau", "qtd_consultas", "idade"],
        binned={"renda": "renda_bin"}, categorical=["uf"], id_col="cpf_hash", sensitive_cols=["nome_cliente"],
        thresholds={"default": {"ids_lost_pct": (0.01, 0.05), "bin_mean_pct": (0.05, 0.10)}},
        output_dir=OUTPUT, **TABLES,
    )
    safras = monitor_safras(
        base.where("dt_foto = '2025-01-05'"), "demo_safras", "safra", ["score_bureau", "qtd_consultas", "idade"],
        binned={"renda": "renda_bin"}, categorical=["uf"], output_dir=OUTPUT, **TABLES,
    )
    ids = monitor_safras(
        make_panel_data(spark), "demo_ids", "mes_ref", ["valor"], categorical=["canal"],
        id_col="id_entidade", state_cols=["estado"],
        thresholds={"default": {"ids_lost_unjustified_pct": (0.01, 0.02)}}, output_dir=OUTPUT, **TABLES,
    )
    print("Modo fotos:", snapshots.report_path)
    print("Modo safras:", safras.report_path)
    print("Ids:", ids.report_path)
    print("Tabelas (Parquet):", TABLES["local_tables_dir"])
    spark.stop()


if __name__ == "__main__":
    main()
