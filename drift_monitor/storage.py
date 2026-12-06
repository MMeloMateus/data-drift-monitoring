"""Gravação dos artefatos: tabelas Delta no Unity Catalog e pasta por execução.

Todas as tabelas são reais e persistentes (``CREATE TABLE IF NOT EXISTS``), nunca
*temp views*. Este arquivo é a única fonte do esquema. Para trocar ``CLUSTER BY`` por
``PARTITIONED BY (monitor_name)`` em runtimes anteriores ao DBR 13.3, altere
``CLUSTERING``.

Modo de teste (``local_dir``): as mesmas quatro tabelas, com o mesmo esquema, são gravadas
como Parquet em ``<local_dir>/<catalog>.<schema>.<prefix>_<tabela>/``. Serve para testar
localmente, onde não há Delta nem Unity Catalog; não deve ser usado em produção.
"""

import os
import re
from datetime import datetime

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from drift_monitor.comparison import clean

IDENTIFIER = re.compile(r"^[a-z0-9_]+$")
TABLES = ("runs", "metrics", "semaforo", "observations")
HIDDEN_FROM_FILES = ("min", "max")  # extremos costumam ser um único cliente

CLUSTERING = {
    "runs": "CLUSTER BY (monitor_name, run_ts)",
    "metrics": "CLUSTER BY (monitor_name, feature, safra)",
    "semaforo": "CLUSTER BY (monitor_name, feature, safra)",
    "observations": "CLUSTER BY (monitor_name)",
}

COLUMNS = {
    "runs": """
  run_id               STRING    NOT NULL COMMENT 'Id único da execução (uuid).',
  run_ts               TIMESTAMP NOT NULL COMMENT 'Início da execução (UTC).',
  monitor_name         STRING    NOT NULL COMMENT 'Nome do monitor; agrupa execuções da mesma base.',
  mode                 STRING    NOT NULL COMMENT 'safras | snapshots.',
  source               STRING             COMMENT 'Tabela de origem (catalog.schema.tabela) ou "dataframe".',
  source_delta_version BIGINT             COMMENT 'Versão Delta da origem lida; permite time travel. Nulo se a entrada foi DataFrame.',
  reference            STRING    NOT NULL COMMENT 'Regra de referência: previous | first | valor.',
  params_json          STRING    NOT NULL COMMENT 'Todos os parâmetros da chamada, em JSON (sem valores de dados).',
  code_version         STRING    NOT NULL COMMENT 'Versão do pacote drift_monitor.',
  rows_in              BIGINT    NOT NULL COMMENT 'Linhas lidas da origem.',
  run_user             STRING             COMMENT 'Usuário/serviço que executou.'""",
    "metrics": """
  run_id        STRING  NOT NULL COMMENT 'FK para a tabela runs.',
  monitor_name  STRING  NOT NULL COMMENT 'Nome do monitor.',
  safra         STRING  NOT NULL COMMENT 'Safra (texto, ex.: 2024-03).',
  snapshot      STRING           COMMENT 'Data da foto; nulo no modo safras.',
  feature       STRING  NOT NULL COMMENT 'Coluna raw analisada (ou o nome de id_col, quando feature_kind = id).',
  bin_col       STRING           COMMENT 'Coluna binada pareada com a raw (de-para); nulo se não houver.',
  feature_kind  STRING  NOT NULL COMMENT 'numeric | binned | categorical | id.',
  bin           STRING           COMMENT 'Bin, decil ou categoria; nulo para métricas da coluna inteira.',
  metric        STRING  NOT NULL COMMENT 'n, null_pct (fração), mean, std, p1..p99, min, max, share (fração), bin_edge, mean_raw_in_bin, raw_p1_in_bin, raw_p99_in_bin, dup_ids.',
  value         DOUBLE           COMMENT 'Valor da métrica. Nulo se suprimido (n < min_group_size).',
  suppressed    BOOLEAN NOT NULL COMMENT 'true se o grupo tinha n < min_group_size.'""",
    "semaforo": """
  run_id          STRING NOT NULL COMMENT 'FK para a tabela runs.',
  monitor_name    STRING NOT NULL COMMENT 'Nome do monitor.',
  safra           STRING NOT NULL COMMENT 'Safra (texto).',
  snapshot        STRING          COMMENT 'Data da foto; nulo no modo safras.',
  feature         STRING NOT NULL COMMENT 'Coluna raw (ou id_col, quando feature_kind = id).',
  bin_col         STRING          COMMENT 'Coluna binada pareada; nulo se não houver.',
  feature_kind    STRING NOT NULL COMMENT 'numeric | binned | categorical | id.',
  reference_value STRING          COMMENT 'Safra ou foto usada como referência; nulo se sem_referencia.',
  psi             DOUBLE          COMMENT 'PSI contra a referência (nulo para id).',
  mean_pct        DOUBLE          COMMENT 'Variação relativa da média vs. referência, em fração (numeric).',
  null_pp         DOUBLE          COMMENT 'Variação do % de nulos, em pontos percentuais.',
  bin_mean_pct    DOUBLE          COMMENT 'Maior variação relativa (fração) da média da raw dentro de um mesmo bin: indica mudança no de-para.',
  ids_lost_pct    DOUBLE          COMMENT 'Fração de ids da referência ausentes no período (id).',
  ids_new_pct     DOUBLE          COMMENT 'Fração de ids novos em relação à referência (id).',
  ids_lost_justified_pct   DOUBLE COMMENT 'Fração de ids da referência que sumiram após mudança em state_cols (id).',
  ids_lost_unjustified_pct DOUBLE COMMENT 'Fração de ids da referência que sumiram sem mudança em state_cols (id).',
  cor             STRING NOT NULL COMMENT 'verde | amarelo | vermelho | sem_referencia.',
  triggered_by    STRING          COMMENT 'Regras que dispararam, ex.: psi>=0.25; mean_pct>=0.1.'""",
    "observations": """
  observation_id STRING    NOT NULL COMMENT 'Id único (uuid).',
  created_ts     TIMESTAMP NOT NULL COMMENT 'Momento do registro (UTC).',
  monitor_name   STRING    NOT NULL COMMENT 'Nome do monitor.',
  feature        STRING             COMMENT 'Nulo = vale para o monitor todo.',
  safra          STRING             COMMENT 'Nulo = todas as safras.',
  snapshot       STRING             COMMENT 'Nulo = todas as fotos.',
  text           STRING    NOT NULL COMMENT 'O que aconteceu (ex.: troca de fornecedor).',
  author         STRING    NOT NULL COMMENT 'Quem registrou.'""",
}

TABLE_COMMENTS = {
    "runs": "Auditoria: uma linha por execução concluída do Data Drift Monitoring.",
    "metrics": "Estatísticas descritivas por feature, safra e foto. Não contém comparações nem valores de id ou de colunas sensíveis.",
    "semaforo": "Semáforo de drift por feature, safra e foto, com a regra que explica a cor.",
    "observations": "Anotações de eventos históricos que explicam drifts.",
}


def table_names(
    catalog: str | None,
    schema: str | None,
    prefix: str | None,
    output_tables: dict[str, str] | None = None,
) -> dict[str, str] | None:
    """Monta o nome completo das quatro tabelas.

    O padrão é ``<catalog>.<schema>.<prefix>_<tabela>``. ``output_tables`` define o nome
    completo (``catalogo.esquema.tabela``) de tabelas específicas, por exemplo para gravar
    ``observations`` num esquema diferente. Sem ``catalog``/``schema``/``prefix``,
    ``output_tables`` precisa trazer as quatro tabelas.

    Returns:
        ``{"runs": ..., "metrics": ..., "semaforo": ..., "observations": ...}``, ou
        ``None`` se nenhum destino for informado.

    Raises:
        ValueError: só parte dos parâmetros informada, tabela desconhecida ou
            identificador inválido.
    """
    output_tables = dict(output_tables or {})
    unknown = set(output_tables) - set(TABLES)
    if unknown:
        raise ValueError(f"output_tables: tabelas desconhecidas {sorted(unknown)}; use {list(TABLES)}.")
    for table, full_name in output_tables.items():
        if len(full_name.split(".")) != 3 or not all(IDENTIFIER.match(p) for p in full_name.split(".")):
            raise ValueError(f"output_tables['{table}']='{full_name}' inválido: use catalogo.esquema.tabela, "
                             "só com letras minúsculas, números e '_'.")

    parts = {"output_catalog": catalog, "output_schema": schema, "table_prefix": prefix}
    given = [v is not None for v in parts.values()]
    if not any(given):
        if not output_tables:
            return None
        missing = [t for t in TABLES if t not in output_tables]
        if missing:
            raise ValueError(f"output_tables sem {missing}: informe as quatro tabelas ou "
                             "output_catalog, output_schema e table_prefix.")
        return {t: output_tables[t] for t in TABLES}
    if not all(given):
        raise ValueError("Informe output_catalog, output_schema e table_prefix juntos (ou nenhum deles).")
    for name, value in parts.items():
        if not IDENTIFIER.match(value):
            raise ValueError(f"{name}='{value}' inválido: use só letras minúsculas, números e '_'.")
    return {t: output_tables.get(t, f"{catalog}.{schema}.{prefix}_{t}") for t in TABLES}


def create_table_sql(table: str, full_name: str) -> str:
    """SQL de criação de uma das quatro tabelas."""
    return (
        f"CREATE TABLE IF NOT EXISTS {full_name} ({COLUMNS[table]}\n) USING DELTA\n"
        f"{CLUSTERING[table]}\nCOMMENT '{TABLE_COMMENTS[table]}'"
    )


def table_schema(spark: SparkSession, table: str) -> StructType:
    """Esquema Spark de uma das tabelas, derivado do mesmo DDL usado no ``CREATE TABLE``."""
    return spark.createDataFrame([], COLUMNS[table].strip()).schema


def local_table_path(local_dir: str, full_name: str) -> str:
    """Pasta Parquet que simula a tabela ``full_name`` no modo de teste."""
    return os.path.join(local_dir, full_name)


def ensure_tables(spark: SparkSession, names: dict[str, str], local_dir: str | None = None) -> None:
    """Cria as tabelas que ainda não existem (no modo de teste, a pasta surge no 1º append)."""
    if local_dir:
        return
    for table, full_name in names.items():
        spark.sql(create_table_sql(table, full_name))


def append_table(
    spark: SparkSession, pdf: pd.DataFrame, table: str, names: dict[str, str], local_dir: str | None = None
) -> None:
    """Acrescenta linhas (append) a uma das tabelas, sempre com o esquema do DDL."""
    schema = table_schema(spark, table)
    df = spark.createDataFrame(clean(pdf)[schema.fieldNames()], schema=schema)
    if local_dir:
        df.write.mode("append").parquet(local_table_path(local_dir, names[table]))
    else:
        df.write.mode("append").saveAsTable(names[table])


def read_table(spark: SparkSession, table: str, names: dict[str, str], local_dir: str | None = None) -> DataFrame:
    """Lê uma das tabelas (Delta ou, no modo de teste, a pasta Parquet).

    No modo de teste, uma tabela ainda não gravada é devolvida vazia, com o esquema correto.
    """
    if not local_dir:
        return spark.table(names[table])
    path = local_table_path(local_dir, names[table])
    if not os.path.exists(path):
        return spark.createDataFrame([], table_schema(spark, table))
    return spark.read.parquet(path)


def source_delta_version(spark: SparkSession, table: str | None) -> int | None:
    """Versão Delta atual da tabela de origem, para reprodução por time travel."""
    if not table:
        return None
    try:
        return int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"])
    except Exception:  # origem não é Delta (ou sem permissão): a versão fica nula
        return None


def suppress(metrics: pd.DataFrame, min_group_size: int) -> pd.DataFrame:
    """Marca e anula métricas de grupos com menos de ``min_group_size`` registros."""
    result = metrics.copy()
    result["suppressed"] = result["n_group"].notna() & (result["n_group"] < min_group_size)
    result.loc[result["suppressed"], "value"] = float("nan")
    return result


def shareable_metrics(metrics: pd.DataFrame) -> pd.DataFrame:
    """Métricas que podem ir para arquivos (CSV/HTML): sem mínimo e máximo."""
    return metrics[~metrics["metric"].isin(HIDDEN_FROM_FILES)].drop(columns=["n_group"], errors="ignore")


def write_run_folder(
    output_dir: str,
    monitor_name: str,
    run_ts: datetime,
    run_id: str,
    metrics: pd.DataFrame,
    semaforo: pd.DataFrame,
    html: str,
) -> str:
    """Grava ``report.html``, ``metrics.csv`` e ``semaforo.csv`` numa pasta da execução.

    Returns:
        Caminho da pasta criada: ``<output_dir>/<monitor_name>/<data>_<run_id>``.
    """
    folder = os.path.join(output_dir, monitor_name, f"{run_ts:%Y%m%d_%H%M%S}_{run_id[:8]}")
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(folder, "report.html"), "w", encoding="utf-8") as file:
        file.write(html)
    shareable_metrics(metrics).to_csv(os.path.join(folder, "metrics.csv"), index=False)
    semaforo.to_csv(os.path.join(folder, "semaforo.csv"), index=False)
    return folder


def read_observations(
    spark: SparkSession, names: dict[str, str] | None, monitor_name: str, local_dir: str | None = None
) -> pd.DataFrame:
    """Observações registradas para o monitor (vazio se não houver tabelas)."""
    columns = ["created_ts", "feature", "safra", "snapshot", "text", "author"]
    if not names:
        return pd.DataFrame(columns=columns)
    rows = read_table(spark, "observations", names, local_dir).where(f"monitor_name = '{monitor_name}'")
    return rows.select(*columns).orderBy("created_ts").toPandas()
