# Databricks notebook source
# MAGIC %md
# MAGIC # Job: monitoramento de fotos empilhadas
# MAGIC
# MAGIC Tarefa para um Job do Databricks, disparada após cada atualização da tabela
# MAGIC empilhada (*table update trigger*) ou agendada logo após a carga. Todos os
# MAGIC parâmetros vêm dos widgets, que o Job preenche.
# MAGIC
# MAGIC | Widget | Exemplo |
# MAGIC |---|---|
# MAGIC | `source_table` | `risco.features.fs_pf_empilhada` |
# MAGIC | `monitor_name` | `fs_pf` |
# MAGIC | `safra_col` / `snapshot_col` | `safra` / `dt_foto` |
# MAGIC | `features` | `score_bureau,qtd_consultas` |
# MAGIC | `binned_json` | `{"renda": "renda_bin"}` |
# MAGIC | `categorical` | `uf` |
# MAGIC | `id_col` | `cpf_hash` |
# MAGIC | `sensitive_cols` | `nome_cliente` |
# MAGIC | `reference` | `previous` |
# MAGIC | `thresholds_json` | `{"default": {"psi": [0.1, 0.25]}}` |
# MAGIC | `output_catalog` / `output_schema` / `table_prefix` | `risco` / `monitoring` / `fs_pf` |
# MAGIC | `output_tables_json` (opcional) | `{"observations": "risco.governanca.drift_obs"}` |
# MAGIC | `output_dir` | `/Volumes/risco/monitoring/arquivos/fs_pf` |

# COMMAND ----------

# MAGIC %pip install plotly

# COMMAND ----------

import json
import os
import sys

sys.path.append(os.path.abspath(".."))  # raiz do repositório (Git folder)

from drift_monitor import monitor_snapshots  # noqa: E402

WIDGETS = [
    "source_table", "monitor_name", "safra_col", "snapshot_col", "features", "binned_json", "categorical",
    "id_col", "sensitive_cols", "reference", "thresholds_json", "output_catalog", "output_schema",
    "table_prefix", "output_tables_json", "output_dir",
]
for name in WIDGETS:
    dbutils.widgets.text(name, "")  # noqa: F821
w = {name: dbutils.widgets.get(name).strip() for name in WIDGETS}  # noqa: F821


def split(value: str) -> list[str]:
    """Converte 'a, b' em ['a', 'b']."""
    return [v.strip() for v in value.split(",") if v.strip()]


# COMMAND ----------

result = monitor_snapshots(
    w["source_table"],
    monitor_name=w["monitor_name"],
    safra_col=w["safra_col"],
    snapshot_col=w["snapshot_col"],
    features=split(w["features"]),
    binned=json.loads(w["binned_json"] or "{}"),
    categorical=split(w["categorical"]),
    id_col=w["id_col"] or None,
    sensitive_cols=split(w["sensitive_cols"]),
    reference=w["reference"] or "previous",
    thresholds={k: {r: tuple(v) for r, v in rules.items()} for k, rules in json.loads(w["thresholds_json"] or "{}").items()},
    output_catalog=w["output_catalog"] or None,
    output_schema=w["output_schema"] or None,
    table_prefix=w["table_prefix"] or None,
    output_tables=json.loads(w["output_tables_json"] or "{}"),
    output_dir=w["output_dir"] or None,
)

red = result.semaforo[result.semaforo["cor"] == "vermelho"]
print(f"run_id={result.run_id} · vermelhos={len(red)} · relatório={result.report_path}")
