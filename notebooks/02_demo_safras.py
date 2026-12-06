# Databricks notebook source
# MAGIC %md
# MAGIC # Demonstração: `monitor_safras` (uma foto, várias safras)
# MAGIC
# MAGIC Usa apenas a primeira foto da base sintética. Resultado esperado: `score_bureau`
# MAGIC vermelho em 2024-08 (a média sobe 15% a partir dessa safra) e `uf` amarelo em 2024-06.

# COMMAND ----------

# MAGIC %pip install plotly

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))  # raiz do repositório (Git folder)

from drift_monitor import monitor_safras  # noqa: E402
from drift_monitor.synthetic import make_credit_data  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("output_dir", "")  # noqa: F821
output_dir = dbutils.widgets.get("output_dir") or None  # noqa: F821

one_photo = make_credit_data(spark, n_per_safra=5000).where("dt_foto = '2025-01-05'")  # noqa: F821

result = monitor_safras(
    one_photo,
    monitor_name="demo_safras",
    safra_col="safra",
    features=["score_bureau", "qtd_consultas", "idade"],
    binned={"renda": "renda_bin"},
    categorical=["uf"],
    reference="previous",
    output_dir=output_dir,
)
print("Relatório:", result.report_path)
display(result.semaforo)  # noqa: F821
