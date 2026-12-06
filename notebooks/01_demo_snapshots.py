# Databricks notebook source
# MAGIC %md
# MAGIC # Demonstração: `monitor_snapshots` (fotos empilhadas)
# MAGIC
# MAGIC Gera uma base sintética com 12 safras e 3 fotos, com alterações injetadas na última
# MAGIC foto, e executa o monitoramento. Resultado esperado no relatório:
# MAGIC
# MAGIC * `qtd_consultas`: vermelho na última foto (25% de nulos no recálculo);
# MAGIC * `renda` binada: vermelho na última foto (a régua dos bins mudou);
# MAGIC * `cpf_hash`: amarelo (2% dos ids sumiram);
# MAGIC * demais features: verde.

# COMMAND ----------

# MAGIC %pip install plotly

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))  # raiz do repositório (Git folder)

from drift_monitor import add_observation, monitor_snapshots  # noqa: E402
from drift_monitor.synthetic import make_credit_data  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("output_catalog", "")  # noqa: F821
dbutils.widgets.text("output_schema", "")  # noqa: F821
dbutils.widgets.text("table_prefix", "demo_drift")  # noqa: F821
dbutils.widgets.text("output_dir", "")  # noqa: F821  ex.: /Volumes/<catalogo>/<esquema>/<volume>/drift

catalog = dbutils.widgets.get("output_catalog") or None  # noqa: F821
schema = dbutils.widgets.get("output_schema") or None  # noqa: F821
prefix = dbutils.widgets.get("table_prefix") if catalog else None  # noqa: F821
output_dir = dbutils.widgets.get("output_dir") or None  # noqa: F821

# COMMAND ----------

base = make_credit_data(spark, n_safras=12, n_snapshots=3, n_per_safra=5000)  # noqa: F821
display(base.limit(10))  # noqa: F821

# COMMAND ----------

result = monitor_snapshots(
    base,
    monitor_name="demo_fotos",
    safra_col="safra",
    snapshot_col="dt_foto",
    features=["score_bureau", "qtd_consultas", "idade"],
    binned={"renda": "renda_bin"},
    categorical=["uf"],
    id_col="cpf_hash",
    sensitive_cols=["nome_cliente"],
    reference="previous",
    thresholds={"default": {"ids_lost_pct": (0.01, 0.05), "bin_mean_pct": (0.05, 0.10)}},
    output_catalog=catalog,
    output_schema=schema,
    table_prefix=prefix,
    output_dir=output_dir,
)
print("Relatório:", result.report_path)
display(result.semaforo[result.semaforo["cor"].isin(["amarelo", "vermelho"])])  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC Exemplo de observação (contexto para o relatório e para o Genie). Requer as tabelas.

# COMMAND ----------

if catalog:
    add_observation(
        text="Reprocessamento do fornecedor de renda com nova régua de faixas.",
        author="demo",
        monitor_name="demo_fotos",
        output_catalog=catalog,
        output_schema=schema,
        table_prefix=prefix,
        feature="renda",
        snapshot="2025-03-05",
    )
