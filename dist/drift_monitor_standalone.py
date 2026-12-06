# Databricks notebook source
# MAGIC %md
# MAGIC # drift_monitor (versão copiar e colar) · v0.6.0
# MAGIC
# MAGIC Arquivo **gerado automaticamente** por `scripts/build_standalone.py`. Não edite à mão:
# MAGIC altere o pacote `drift_monitor/` e gere de novo.
# MAGIC
# MAGIC **Como usar sem Git folder**
# MAGIC 1. Opcional: `%pip install plotly` para ter gráficos no HTML (sem ele, o HTML sai sem gráficos).
# MAGIC 2. Copie todo este arquivo, cole numa célula de um notebook e execute.
# MAGIC    (Alternativa: importe o arquivo como notebook e use `%run ./drift_monitor_standalone`.)
# MAGIC 3. As funções `monitor_snapshots`, `monitor_safras` e `add_observation` ficam
# MAGIC    disponíveis no notebook. Exemplos no README do repositório.

# COMMAND ----------

__version__ = "0.6.0"

import html
import json
import math
import os
import pandas as pd
import re
import unicodedata
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.types import StructType
from typing import Iterable

# ============================================================================
# drift_monitor/sensitive_columns.py
# ============================================================================

"""Regra padrão de colunas sensíveis.

Uma coluna sensível nunca é lida para cálculo nem gravada em tabela, CSV ou HTML.
A regra compara **pedaços** do nome da coluna, e não o nome inteiro, para pegar as
derivações (``cpf_raiz``, ``nr_cpf``, ``cnpj_basico``...) sem falso positivo de
substring (``margem`` contém "rg", mas não tem o pedaço ``rg``).

Para incluir um termo novo, basta adicioná-lo a uma das duas listas abaixo.
"""


# Pedaços de nome (separados por "_", "-", "." ou espaço) que tornam a coluna sensível.
SENSITIVE_TOKENS = {
    "cpf",
    "cnpj",
    "rg",
    "documento",
}

# Grafias "coladas", sem separador, comparadas com o nome inteiro já normalizado.
SENSITIVE_NAMES = {
    "cpfcnpj",
    "nrcpf",
    "nrcnpj",
    "nrdocumento",
    "numdocumento",
    "nudocumento",
    "nrdoc",
    "nr_doc",
    "num_doc",
    "nrrg",
}


def _normalize(column: str) -> str:
    """Retorna o nome em minúsculas e sem acentos."""
    without_accents = unicodedata.normalize("NFKD", column).encode("ascii", "ignore").decode()
    return without_accents.lower().strip()


def is_sensitive(column: str) -> bool:
    """Indica se a coluna é sensível pela regra padrão."""
    name = _normalize(column)
    tokens = set(re.split(r"[_\-.\s]+", name))
    return name in SENSITIVE_NAMES or bool(tokens & SENSITIVE_TOKENS)


def find_sensitive(columns: Iterable[str], extra: Iterable[str] = ()) -> list[str]:
    """Lista as colunas sensíveis: regra padrão + colunas informadas em ``extra``.

    Args:
        columns: colunas da tabela de entrada.
        extra: colunas declaradas sensíveis na chamada (``sensitive_cols``).

    Returns:
        As colunas de ``columns`` que são sensíveis, na ordem original.
    """
    extra_normalized = {_normalize(c) for c in extra}
    return [c for c in columns if is_sensitive(c) or _normalize(c) in extra_normalized]

# ============================================================================
# drift_monitor/profiling.py
# ============================================================================

"""Estatísticas descritivas por período, calculadas no Spark.

Só agregados saem do Spark: contagens, médias, quantis e distribuições. Nenhuma linha
individual, nenhum valor de id. A entrada já vem com as colunas ``safra`` e ``snapshot``
padronizadas como texto (``snapshot`` nulo no modo safras).

A saída é um ``pandas.DataFrame`` longo (uma linha por métrica) com as colunas
``PROFILE_COLUMNS``. A coluna ``n_group`` guarda quantos registros sustentam a linha,
usada depois na supressão de grupos pequenos.
"""


KEYS = ["safra", "snapshot"]
PROFILE_COLUMNS = KEYS + ["feature", "bin_col", "feature_kind", "bin", "metric", "value", "n_group"]
QUANTILES = {"p1": 0.01, "p5": 0.05, "p25": 0.25, "p50": 0.50, "p75": 0.75, "p95": 0.95, "p99": 0.99}
NULL_LABEL = "nulo"


def decile_edges(df: DataFrame, features: list[str], axis_col: str) -> dict[str, list[float]]:
    """Calcula as bordas de decil de cada feature no ponto mais antigo do eixo.

    A grade fica fixa entre períodos e entre execuções, porque o ponto mais antigo não
    muda quando chegam dados novos. Bordas repetidas (features constantes ou de baixa
    cardinalidade) são removidas.
    """
    if not features:
        return {}
    earliest = df.agg(F.min(axis_col)).first()[0]
    first_point = df.filter(F.col(axis_col) == earliest)
    probs = [i / 10 for i in range(1, 10)]
    columns = [first_point[f].cast("double").alias(f) for f in features]
    quantiles = first_point.select(*columns).approxQuantile(features, probs, 0.001)
    return {f: sorted(set(q)) for f, q in zip(features, quantiles)}


def _decile_label(x: Column, edges: list[float]) -> Column:
    """Rótulo do decil (``d01``, ``d02``...) de ``x`` segundo as bordas."""
    position = F.lit(1)
    for edge in edges:
        position = position + F.when(x > edge, 1).otherwise(0)
    return F.when(x.isNull(), NULL_LABEL).otherwise(F.format_string("d%02d", position))


def _label(col: Column) -> Column:
    """Rótulo de bin/categoria como texto, com nulos explícitos."""
    return F.coalesce(col.cast("string"), F.lit(NULL_LABEL))


def _numeric_stats(df: DataFrame, numeric: list[str], binned: dict[str, str]) -> pd.DataFrame:
    """Contagem, % nulos, média, desvio, quantis, mínimo e máximo de cada feature numérica."""
    rows = F.array(*[F.struct(F.lit(f).alias("feature"), F.col(f).cast("double").alias("x")) for f in numeric])
    stacked = df.select(*KEYS, F.explode(rows).alias("s")).select(*KEYS, "s.feature", "s.x")
    stats = stacked.groupBy(*KEYS, "feature").agg(
        F.count(F.lit(1)).alias("n"),
        (1 - F.count("x") / F.count(F.lit(1))).alias("null_pct"),
        F.mean("x").alias("mean"),
        F.stddev("x").alias("std"),
        F.percentile_approx("x", list(QUANTILES.values())).alias("q"),
        F.min("x").alias("min"),
        F.max("x").alias("max"),
    ).toPandas()

    for i, name in enumerate(QUANTILES):
        stats[name] = stats["q"].map(lambda q, i=i: q[i] if q is not None else None)
    metrics = ["n", "null_pct", "mean", "std", *QUANTILES, "min", "max"]
    stats["n_group"] = stats["n"]
    long = stats.melt(id_vars=KEYS + ["feature", "n_group"], value_vars=metrics, var_name="metric")
    long["feature_kind"] = "numeric"
    long["bin"] = None
    long["bin_col"] = long["feature"].map(binned)
    return long[PROFILE_COLUMNS]


def _distributions(
    df: DataFrame,
    numeric: list[str],
    binned: dict[str, str],
    categorical: list[str],
    edges: dict[str, list[float]],
) -> pd.DataFrame:
    """Distribuição por decil (numéricas), por bin (binadas) e por categoria."""

    def item(feature, bin_col, kind, label, x):
        return F.struct(
            F.lit(feature).alias("feature"),
            F.lit(bin_col).cast("string").alias("bin_col"),
            F.lit(kind).alias("feature_kind"),
            label.alias("bin"),
            x.cast("double").alias("x"),
        )

    items = [item(f, binned.get(f), "numeric", _decile_label(F.col(f), edges[f]), F.lit(None)) for f in numeric]
    items += [item(raw, b, "binned", _label(F.col(b)), F.col(raw)) for raw, b in binned.items()]
    items += [item(c, None, "categorical", _label(F.col(c)), F.lit(None)) for c in categorical]
    if not items:
        return pd.DataFrame(columns=PROFILE_COLUMNS)

    group = KEYS + ["feature", "bin_col", "feature_kind", "bin"]
    stacked = df.select(*KEYS, F.explode(F.array(*items)).alias("s")).select(*KEYS, "s.*")
    dist = stacked.groupBy(*group).agg(
        F.count(F.lit(1)).alias("n"),
        F.mean("x").alias("mean_raw_in_bin"),
        F.percentile_approx("x", [0.01, 0.99]).alias("q"),
    ).toPandas()

    totals = dist.groupby(KEYS + ["feature", "feature_kind"], dropna=False)["n"].transform("sum")
    dist["share"] = dist["n"] / totals
    dist["raw_p1_in_bin"] = dist["q"].map(lambda q: q[0] if q is not None else None)
    dist["raw_p99_in_bin"] = dist["q"].map(lambda q: q[1] if q is not None else None)

    metrics = ["n", "share", "mean_raw_in_bin", "raw_p1_in_bin", "raw_p99_in_bin"]
    dist["n_group"] = dist["n"]
    long = dist.melt(id_vars=group + ["n_group"], value_vars=metrics, var_name="metric")
    long = long[(long["feature_kind"] == "binned") | long["metric"].isin(["n", "share"])]
    return long[PROFILE_COLUMNS]


def _duplicated_ids(df: DataFrame, id_col: str) -> pd.DataFrame:
    """Quantidade de ids duplicados por período. Só a contagem sai do Spark."""
    counts = df.groupBy(*KEYS).agg(
        F.count(F.lit(1)).alias("n"),
        F.countDistinct(id_col).alias("distinct"),
    ).toPandas()
    counts["value"] = counts["n"] - counts["distinct"]
    counts = counts.assign(feature=id_col, bin_col=None, feature_kind="id", bin=None, metric="dup_ids")
    counts["n_group"] = counts["n"]
    return counts[PROFILE_COLUMNS]


def _edge_rows(df: DataFrame, edges: dict[str, list[float]], binned: dict[str, str]) -> pd.DataFrame:
    """Bordas de decil gravadas como métrica ``bin_edge``, no ponto em que foram calculadas."""
    first = df.select(*KEYS).orderBy(F.col("snapshot").asc_nulls_first(), "safra").first()
    rows = [
        {"safra": first["safra"], "snapshot": first["snapshot"], "feature": f, "bin_col": binned.get(f),
         "feature_kind": "numeric", "bin": f"e{i}", "metric": "bin_edge", "value": edge, "n_group": None}
        for f, values in edges.items()
        for i, edge in enumerate(values, start=1)
    ]
    return pd.DataFrame(rows, columns=PROFILE_COLUMNS)


def profile(
    df: DataFrame,
    features: list[str],
    binned: dict[str, str],
    categorical: list[str],
    id_col: str | None,
    edges: dict[str, list[float]],
) -> pd.DataFrame:
    """Calcula todas as estatísticas descritivas por safra e foto.

    Args:
        df: base com ``safra`` e ``snapshot`` em texto, já sem colunas sensíveis.
        features: features numéricas (raw). As raws de ``binned`` devem estar aqui.
        binned: de-para raw -> coluna binada.
        categorical: colunas categóricas declaradas.
        id_col: coluna de id, usada apenas para contar duplicados.
        edges: bordas de decil por feature numérica (``decile_edges``).

    Returns:
        DataFrame longo com as colunas ``PROFILE_COLUMNS``.
    """
    parts = [_distributions(df, features, binned, categorical, edges)]
    if features:
        parts.append(_numeric_stats(df, features, binned))
        parts.append(_edge_rows(df, edges, binned))
    if id_col:
        parts.append(_duplicated_ids(df, id_col))
    parts = [p for p in parts if not p.empty]
    result = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=PROFILE_COLUMNS)
    result["value"] = pd.to_numeric(result["value"], errors="coerce").astype("float64")
    return result

# ============================================================================
# drift_monitor/comparison.py
# ============================================================================

"""Comparação de cada período com a sua referência.

Trabalha sobre os agregados de ``profiling.profile`` (poucas linhas, em pandas). A única
exceção é ``id_churn``, que precisa dos ids e por isso roda no Spark; dele só saem
contagens.

Convenção: todas as colunas terminadas em ``_pct`` são frações (0,07 = 7%). ``null_pp``
é a variação do % de nulos em pontos percentuais.
"""




ANALYSIS = ["feature", "bin_col", "feature_kind"]
COMPARISON_COLUMNS = KEYS + ANALYSIS + [
    "reference_value", "psi", "mean_pct", "null_pp", "bin_mean_pct", "ids_lost_pct", "ids_new_pct",
    "ids_lost_justified_pct", "ids_lost_unjustified_pct",
]
EPSILON = 1e-4


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """Troca NaN por None nas colunas não numéricas, para que chaves nulas se comparem bem.

    Necessário porque o pandas 3 representa texto ausente como NaN, e o pandas 1.x/2.x
    (Databricks) como None.
    """
    df = df.copy()
    for column in df.columns:
        if not pd.api.types.is_numeric_dtype(df[column]):
            df[column] = df[column].astype(object).where(df[column].notna(), None)
    return df


def reference_map(points: pd.DataFrame, axis: str, reference: str) -> pd.DataFrame:
    """Liga cada período (safra, foto) ao período usado como referência.

    Args:
        points: períodos distintos, com as colunas ``safra`` e ``snapshot``.
        axis: ``"safra"`` (modo safras) ou ``"snapshot"`` (modo fotos, por safra).
        reference: ``"previous"``, ``"first"`` ou um valor do eixo.

    Returns:
        ``points`` com ``ref_safra`` e ``ref_snapshot``, nulos quando não há referência
        (primeiro ponto, ou valor de referência ausente naquela safra).
    """
    other = "safra" if axis == "snapshot" else "snapshot"
    rows = []
    for _, group in clean(points).groupby(other, dropna=False):
        values = sorted(group[axis].unique())
        for i, value in enumerate(values):
            if reference == "previous":
                ref = values[i - 1] if i > 0 else None
            elif reference == "first":
                ref = values[0] if i > 0 else None
            else:
                ref = reference if reference in values and reference != value else None
            own_other = group[other].iloc[0]
            rows.append({
                axis: value,
                other: own_other,
                f"ref_{axis}": ref,
                f"ref_{other}": own_other if ref is not None else None,
            })
    return pd.DataFrame(rows, columns=KEYS + ["ref_safra", "ref_snapshot"])


def psi(expected: dict, actual: dict) -> float:
    """Population Stability Index entre duas distribuições ``{bin: fração}``.

    Bins presentes em só uma das distribuições recebem ``EPSILON``.
    """
    total = 0.0
    for b in set(expected) | set(actual):
        e = max(expected.get(b, 0.0), EPSILON)
        a = max(actual.get(b, 0.0), EPSILON)
        total += (a - e) * math.log(a / e)
    return total


def _relative_change(current, ref):
    """Variação relativa; nula quando a referência é 0 ou ausente."""
    if current is None or ref is None or ref == 0 or pd.isna(current) or pd.isna(ref):
        return None
    return (current - ref) / abs(ref)


def compare(metrics: pd.DataFrame, ref_map: pd.DataFrame) -> pd.DataFrame:
    """Compara cada período com a sua referência, para cada feature e análise.

    Returns:
        Uma linha por período x (feature, bin_col, feature_kind), com
        ``COMPARISON_COLUMNS``. ``ids_lost_pct``/``ids_new_pct`` ficam nulos aqui e são
        preenchidos por ``id_churn``.
    """
    metrics = clean(metrics)
    group_cols = KEYS + ANALYSIS
    shares, scalars, bin_means = {}, {}, {}
    for key, group in metrics.groupby(group_cols, dropna=False):
        key = tuple(None if pd.isna(k) else k for k in key)
        by_metric = {m: g for m, g in group.groupby("metric")}
        if "share" in by_metric:
            shares[key] = dict(zip(by_metric["share"]["bin"], by_metric["share"]["value"]))
        if "mean_raw_in_bin" in by_metric:
            bin_means[key] = dict(zip(by_metric["mean_raw_in_bin"]["bin"], by_metric["mean_raw_in_bin"]["value"]))
        whole = group[group["bin"].isna()]
        scalars[key] = dict(zip(whole["metric"], whole["value"]))

    refs = {(r.safra, r.snapshot): (r.ref_safra, r.ref_snapshot) for r in clean(ref_map).itertuples()}
    rows = []
    for key in sorted(set(shares) | set(scalars), key=str):
        period, analysis = key[:2], key[2:]
        ref_period = refs.get(period, (None, None))
        has_ref = ref_period[0] is not None
        ref_key = ref_period + analysis
        row = dict(zip(group_cols, key))
        row["reference_value"] = (ref_period[1] if period[1] is not None else ref_period[0]) if has_ref else None
        if has_ref and key in shares and ref_key in shares:
            row["psi"] = psi(shares[ref_key], shares[key])
        if has_ref and analysis[2] == "numeric":
            current, ref = scalars.get(key, {}), scalars.get(ref_key, {})
            row["mean_pct"] = _relative_change(current.get("mean"), ref.get("mean"))
            if current.get("null_pct") is not None and ref.get("null_pct") is not None:
                row["null_pp"] = 100 * (current["null_pct"] - ref["null_pct"])
        if has_ref and analysis[2] == "binned" and key in bin_means and ref_key in bin_means:
            changes = [_relative_change(v, bin_means[ref_key].get(b)) for b, v in bin_means[key].items()]
            changes = [abs(c) for c in changes if c is not None]
            row["bin_mean_pct"] = max(changes) if changes else None
        rows.append(row)
    return pd.DataFrame(rows, columns=COMPARISON_COLUMNS)


ID_COLUMNS = ["ids_lost_pct", "ids_new_pct", "ids_lost_justified_pct", "ids_lost_unjustified_pct"]


def id_churn(
    spark: SparkSession,
    df: DataFrame,
    id_col: str,
    ref_map: pd.DataFrame,
    axis: str,
    state_cols: list[str] = (),
) -> pd.DataFrame:
    """Ids da referência que sumiram e ids novos, por período (nos dois modos).

    Um id "sumiu" quando está no período de referência e não está no período atual. Com
    ``state_cols``, cada id que sumiu é classificado:

    * **com justificativa**: o valor de alguma coluna de estado mudou em algum momento do
      histórico do id, até o período atual (ex.: um código de situação que passou de 3
      para 7). Qualquer mudança de valor conta, inclusive de/para nulo;
    * **sem justificativa**: o estado nunca mudou e mesmo assim o id deixou de aparecer.

    O histórico é a sequência de pontos do eixo anteriores ao atual: as safras da mesma
    foto (modo safras) ou as fotos da mesma safra (modo fotos).

    Privacidade: ids e estados são usados apenas dentro do Spark, em joins e contagens.
    Somente frações por período saem desta função; nenhum valor de id é coletado.

    Returns:
        ``KEYS`` + ``ID_COLUMNS``, todas as frações sobre os ids da referência (exceto
        ``ids_new_pct``, sobre os ids do período atual). As colunas de justificativa ficam
        nulas quando ``state_cols`` não é informado.
    """
    pairs_pdf = clean(ref_map[ref_map["ref_safra"].notna()])
    if pairs_pdf.empty:
        return pd.DataFrame(columns=KEYS + ID_COLUMNS)
    other = "safra" if axis == "snapshot" else "snapshot"
    # No modo safras a foto é nula; vira texto vazio só para os joins (nulo nunca casa em join).
    pairs = spark.createDataFrame(
        pairs_pdf.fillna({"snapshot": "", "ref_snapshot": ""}),
        "safra string, snapshot string, ref_safra string, ref_snapshot string",
    )
    state = (F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("<nulo>")) for c in state_cols])
             if state_cols else F.lit(""))
    rows = df.where(F.col(id_col).isNotNull()).select(
        "safra", F.coalesce("snapshot", F.lit("")).alias("snapshot"), F.col(id_col).alias("_id"),
        state.alias("_state"),
    )
    ids = rows.select(*KEYS, "_id").distinct()
    current = ids.join(pairs, KEYS)
    previous = (
        ids.withColumnRenamed("safra", "ref_safra").withColumnRenamed("snapshot", "ref_snapshot")
        .join(pairs, ["ref_safra", "ref_snapshot"])
    )
    lost_ids = previous.join(current, KEYS + ["_id"], "left_anti").select(*KEYS, "_id")
    lost = lost_ids.groupBy(*KEYS).agg(F.count("*").alias("lost"))
    new = current.join(previous, KEYS + ["_id"], "left_anti").groupBy(*KEYS).agg(F.count("*").alias("new"))
    ref_n = previous.groupBy(*KEYS).agg(F.count("*").alias("ref_n"))
    cur_n = current.groupBy(*KEYS).agg(F.count("*").alias("cur_n"))
    counts = ref_n.join(cur_n, KEYS, "outer").join(lost, KEYS, "left").join(new, KEYS, "left")

    if state_cols:
        history = rows.select(F.col(other).alias("_h_other"), F.col(axis).alias("_h_axis"), "_id", "_state")
        justified = (
            lost_ids.join(history, "_id")
            .where((F.col(other) == F.col("_h_other")) & (F.col("_h_axis") < F.col(axis)))
            .groupBy(*KEYS, "_id").agg((F.countDistinct("_state") > 1).cast("int").alias("_changed"))
            .groupBy(*KEYS).agg(F.sum("_changed").alias("justified"))
        )
        counts = counts.join(justified, KEYS, "left")
    else:
        counts = counts.withColumn("justified", F.lit(None).cast("long"))

    counts = counts.fillna(0, ["lost", "new"]).toPandas()
    counts["ids_lost_pct"] = counts["lost"] / counts["ref_n"]
    counts["ids_new_pct"] = counts["new"] / counts["cur_n"]
    if state_cols:
        justified_n = counts["justified"].fillna(0)
        counts["ids_lost_justified_pct"] = justified_n / counts["ref_n"]
        counts["ids_lost_unjustified_pct"] = (counts["lost"] - justified_n) / counts["ref_n"]
    else:
        counts["ids_lost_justified_pct"] = counts["ids_lost_unjustified_pct"] = None
    counts["snapshot"] = counts["snapshot"].replace("", None)
    return counts[KEYS + ID_COLUMNS]

# ============================================================================
# drift_monitor/traffic_light.py
# ============================================================================

"""Semáforo: transforma métricas em verde, amarelo ou vermelho.

Módulo independente do restante do pacote (usa apenas ``pandas``), pensado para ser
reaproveitado em qualquer tabela de métricas, não só no monitor de drift.

Limites são pares ``(amarelo, vermelho)`` por regra (= nome de coluna), com um bloco
``"default"`` e blocos específicos por chave (ex.: por feature)::

    thresholds = {
        "default": {"psi": (0.10, 0.25)},
        "renda":   {"psi": (0.05, 0.15), "mean_pct": (0.05, 0.10)},
    }

A cor final é a pior entre as regras, e todas as regras que dispararam são registradas
em ``triggered_by``. Os valores são comparados em módulo (``abs``).

Uso fora do monitor::

    from drift_monitor.traffic_light import classify, validate_thresholds

    limites = validate_thresholds({"default": {"atraso_pct": (0.05, 0.10)}},
                                  rules=["atraso_pct"], defaults={"default": {}})
    resultado = classify(tabela, limites, key_col="indicador", reference_col=None)
"""


RULES = ("psi", "mean_pct", "null_pp", "bin_mean_pct", "ids_lost_pct", "ids_lost_unjustified_pct")
DEFAULT_THRESHOLDS = {"default": {"psi": (0.10, 0.25)}}
COLOR_ORDER = ["verde", "amarelo", "vermelho"]
# Cores usadas no relatório; ficam aqui para que qualquer visualização do semáforo use as mesmas.
COLORS = {"verde": "#3a9d6b", "amarelo": "#e3a21a", "vermelho": "#d64545", "sem_referencia": "#c7c7cc"}
SEVERITY = {"vermelho": 3, "amarelo": 2, "verde": 1, "sem_referencia": 0}


def validate_thresholds(
    thresholds: dict | None,
    rules: tuple | list = RULES,
    defaults: dict = DEFAULT_THRESHOLDS,
) -> dict:
    """Combina os limites informados com o padrão e valida nomes e valores.

    Args:
        thresholds: limites informados pelo usuário (pode ser ``None``).
        rules: regras aceitas (nomes de colunas). Padrão: as regras do monitor de drift.
        defaults: limites aplicados quando o usuário não informa nada.

    Raises:
        ValueError: regra desconhecida ou limite amarelo maior que o vermelho.
    """
    merged = {"default": dict(defaults.get("default", {}))}
    for key, key_rules in (thresholds or {}).items():
        merged.setdefault(key, {}).update(key_rules)
    for key, key_rules in merged.items():
        for rule, limits in key_rules.items():
            if rule not in rules:
                raise ValueError(f"Regra desconhecida '{rule}' em thresholds['{key}']. Use: {tuple(rules)}.")
            yellow, red = limits
            if yellow > red:
                raise ValueError(f"thresholds['{key}']['{rule}']: amarelo ({yellow}) > vermelho ({red}).")
    return merged


def worst(colors) -> str:
    """Pior cor de uma coleção (vermelho > amarelo > verde > sem_referencia)."""
    return max(colors, key=SEVERITY.get, default="sem_referencia")


def _classify_row(row: pd.Series, thresholds: dict, key_col: str | None, reference_col: str | None) -> tuple:
    """Cor e regras disparadas de uma linha."""
    if reference_col and (row[reference_col] is None or pd.isna(row[reference_col])):
        return "sem_referencia", None
    rules = {**thresholds["default"], **(thresholds.get(row[key_col], {}) if key_col else {})}
    color, triggered = "verde", []
    for rule, (yellow, red) in rules.items():
        value = row.get(rule)
        if value is None or pd.isna(value):
            continue
        value = abs(value)
        level = "vermelho" if value >= red else "amarelo" if value >= yellow else None
        if level:
            triggered.append(f"{rule}>={red if level == 'vermelho' else yellow}")
            color = max(color, level, key=COLOR_ORDER.index)
    return color, "; ".join(triggered) or None


def classify(
    df: pd.DataFrame,
    thresholds: dict,
    key_col: str | None = "feature",
    reference_col: str | None = "reference_value",
) -> pd.DataFrame:
    """Adiciona as colunas ``cor`` e ``triggered_by`` a uma tabela de métricas.

    Args:
        df: uma linha por item avaliado; cada regra é uma coluna numérica.
        thresholds: limites já validados por ``validate_thresholds``.
        key_col: coluna usada para buscar limites específicos (``thresholds[<valor>]``);
            ``None`` aplica só o bloco ``"default"``.
        reference_col: coluna que indica se houve referência; linhas com ela nula ficam
            ``sem_referencia``. ``None`` desliga essa verificação.
    """
    result = df.copy()
    classified = [_classify_row(row, thresholds, key_col, reference_col) for _, row in result.iterrows()]
    result["cor"] = [c for c, _ in classified]
    result["triggered_by"] = [t for _, t in classified]
    return result

# ============================================================================
# drift_monitor/synthetic.py
# ============================================================================

"""Geradores de dados sintéticos, com drift injetado em pontos conhecidos.

Servem para demonstração (HTML de exemplo) e para os testes ponta a ponta. O monitor
não depende de domínio: os exemplos usam crédito e uma base genérica em painel apenas
para ilustrar.

* ``make_credit_data``: base empilhada (cada foto ``dt_foto`` contém de novo todas as
  safras), para o modo fotos;
* ``make_panel_data``: os mesmos ids observados mês a mês, para o monitoramento de ids
  no modo safras.

Drift injetado em ``make_credit_data``:

======================  ==============================================================
Coluna                  Comportamento
======================  ==============================================================
``renda``               estável
``renda_bin``           a régua de corte dos bins muda na última foto (de-para)
``score_bureau``        média sobe 15% a partir da 8ª safra (em todas as fotos)
``qtd_consultas``       25% de nulos na última foto (recálculo)
``uf``                  mix muda levemente a partir da 6ª safra
``idade``               estável
``cpf_hash``            2% dos ids somem na última foto
``nome_cliente``        coluna sensível, para demonstrar o descarte
======================  ==============================================================
"""


DRIFT_SAFRA_INDEX = 7  # 8ª safra (índice começa em 0)
UF_SHIFT_SAFRA_INDEX = 5


def _renda_bin(renda: Column, edges: list[float]) -> Column:
    """Converte a renda em faixas ``faixa_1``..``faixa_N`` segundo as bordas dadas."""
    label = F.lit(f"faixa_{len(edges) + 1}")
    for i, edge in reversed(list(enumerate(edges, start=1))):
        label = F.when(renda < edge, F.lit(f"faixa_{i}")).otherwise(label)
    return label


def make_credit_data(
    spark: SparkSession,
    n_safras: int = 12,
    n_snapshots: int = 3,
    n_per_safra: int = 2000,
    seed: int = 42,
) -> DataFrame:
    """Gera uma base empilhada de crédito com drift conhecido.

    Args:
        spark: sessão Spark.
        n_safras: quantidade de safras mensais, a partir de 2024-01.
        n_snapshots: quantidade de fotos empilhadas (a última recebe o drift de recálculo).
        n_per_safra: clientes por safra.
        seed: semente para reprodutibilidade.

    Returns:
        DataFrame com ``dt_foto, safra, cpf_hash, nome_cliente, renda, renda_bin,
        score_bureau, qtd_consultas, idade, uf``.
    """
    safra_idx = (F.col("id") / n_per_safra).cast("int")
    uf_rand = F.col("uf_rand")  # materializado antes: cada F.rand() reavaliado geraria outro número
    uf_sp_share = F.when(safra_idx >= UF_SHIFT_SAFRA_INDEX, 0.50).otherwise(0.40)
    base = spark.range(n_safras * n_per_safra).withColumn("uf_rand", F.rand(seed + 4)).select(
        F.col("id"),
        safra_idx.alias("safra_idx"),
        F.date_format(F.add_months(F.lit("2024-01-01").cast("date"), safra_idx), "yyyy-MM").alias("safra"),
        F.substring(F.sha2(F.concat(F.lit("cliente-"), F.col("id").cast("string")), 256), 1, 16).alias("cpf_hash"),
        F.concat(F.lit("Cliente "), F.col("id").cast("string")).alias("nome_cliente"),
        F.round(F.exp(F.lit(8.0) + 0.6 * F.randn(seed)), 2).alias("renda"),
        (F.lit(600.0) + 60 * F.randn(seed + 1)
         + F.when(safra_idx >= DRIFT_SAFRA_INDEX, 90.0).otherwise(0.0)).alias("score_bureau"),
        F.floor(F.rand(seed + 2) * 10).cast("int").alias("qtd_consultas"),
        (F.lit(18) + F.floor(F.rand(seed + 3) * 60)).cast("int").alias("idade"),
        F.when(uf_rand < uf_sp_share, "SP")
        .when(uf_rand < uf_sp_share + 0.20, "MG")
        .when(uf_rand < uf_sp_share + 0.35, "RJ")
        .when(uf_rand < uf_sp_share + 0.45, "PR")
        .otherwise("BA").alias("uf"),
        F.rand(seed + 5).alias("rand_drop"),
        F.rand(seed + 6).alias("rand_null"),
    )

    snapshots = spark.createDataFrame(
        [(i, f"2025-{i + 1:02d}-05") for i in range(n_snapshots)], ["snapshot_idx", "dt_foto"]
    )
    is_last = F.col("snapshot_idx") == n_snapshots - 1
    stacked = base.crossJoin(snapshots).filter(~(is_last & (F.col("rand_drop") < 0.02)))

    return stacked.select(
        "dt_foto",
        "safra",
        "cpf_hash",
        "nome_cliente",
        "renda",
        F.when(is_last, _renda_bin(F.col("renda"), [2000, 4000, 6000, 10000]))
        .otherwise(_renda_bin(F.col("renda"), [1500, 3000, 5000, 8000])).alias("renda_bin"),
        "score_bureau",
        F.when(is_last & (F.col("rand_null") < 0.25), F.lit(None).cast("int"))
        .otherwise(F.col("qtd_consultas")).alias("qtd_consultas"),
        "idade",
        "uf",
    )


PANEL_UNJUSTIFIED_MONTH = 8  # 9º mês: parte dos ids some sem mudança de estado


def make_panel_data(
    spark: SparkSession,
    n_months: int = 12,
    n_ids: int = 3000,
    seed: int = 7,
) -> DataFrame:
    """Gera uma base em painel (os mesmos ids observados mês a mês), de domínio genérico.

    Serve para demonstrar o monitoramento de ids no modo safras (uma única foto):

    * cerca de 5% dos ids têm uma **mudança de estado** (``estado`` passa de um número
      para outro) num mês aleatório e deixam de aparecer no mês seguinte: saídas
      **com justificativa**;
    * cerca de 3% dos ids deixam de aparecer no 9º mês **sem mudança de estado**: saídas
      **sem justificativa**, que o semáforo deve apontar;
    * ``valor`` e ``canal`` são estáveis.

    Returns:
        DataFrame com ``mes_ref, id_entidade, estado, valor, canal``.
    """
    ids = spark.range(n_ids).select(
        F.col("id"),
        F.substring(F.sha2(F.concat(F.lit("entidade-"), F.col("id").cast("string")), 256), 1, 16).alias("id_entidade"),
        (F.floor(F.rand(seed) * 3) + 1).cast("int").alias("estado_inicial"),
        F.rand(seed + 1).alias("r_saida"),
        (F.lit(2) + F.floor(F.rand(seed + 2) * (n_months - 4))).cast("int").alias("mes_mudanca"),
    )
    months = spark.range(n_months).select(F.col("id").cast("int").alias("m"))
    with_state_change = F.col("r_saida") < 0.05
    unjustified = (F.col("r_saida") >= 0.05) & (F.col("r_saida") < 0.08)
    panel = ids.crossJoin(months).where(
        ~(with_state_change & (F.col("m") > F.col("mes_mudanca")))
        & ~(unjustified & (F.col("m") >= PANEL_UNJUSTIFIED_MONTH))
    )
    return panel.select(
        F.date_format(F.add_months(F.lit("2024-01-01").cast("date"), F.col("m")), "yyyy-MM").alias("mes_ref"),
        "id_entidade",
        F.when(with_state_change & (F.col("m") >= F.col("mes_mudanca")), F.col("estado_inicial") + 3)
        .otherwise(F.col("estado_inicial")).alias("estado"),
        F.round(F.exp(F.lit(5.0) + 0.5 * F.randn(seed + 3)), 2).alias("valor"),
        F.when(F.rand(seed + 4) < 0.6, "digital").otherwise("presencial").alias("canal"),
    )

# ============================================================================
# drift_monitor/storage.py
# ============================================================================

"""Gravação dos artefatos: tabelas Delta no Unity Catalog e pasta por execução.

Todas as tabelas são reais e persistentes (``CREATE TABLE IF NOT EXISTS``), nunca
*temp views*. Este arquivo é a única fonte do esquema. Para trocar ``CLUSTER BY`` por
``PARTITIONED BY (monitor_name)`` em runtimes anteriores ao DBR 13.3, altere
``CLUSTERING``.

Modo de teste (``local_dir``): as mesmas quatro tabelas, com o mesmo esquema, são gravadas
como Parquet em ``<local_dir>/<catalog>.<schema>.<prefix>_<tabela>/``. Serve para testar
localmente, onde não há Delta nem Unity Catalog; não deve ser usado em produção.
"""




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

# ============================================================================
# drift_monitor/report.py
# ============================================================================

"""Relatório HTML autocontido (um único arquivo, abre offline).

O HTML é montado em Python puro, sem bibliotecas de template. Os gráficos usam
``plotly``, que é **opcional**: sem ele, o relatório é gerado mesmo assim, com o resumo,
os alertas e a grade do semáforo, e um aviso no lugar dos gráficos.

Estrutura da página: cabeçalho e indicadores e, logo abaixo, um seletor. A primeira opção,
"Visão geral" (aberta por padrão), traz o resumo do que mudou e a grade do semáforo; as
demais mostram **uma feature por vez**. Os gráficos de cada feature só são desenhados
quando ela é selecionada, o que mantém a página leve.

Privacidade: tudo o que entra aqui fica visível no "inspecionar elemento". Por isso a
função recebe **apenas agregados** já filtrados (``storage.shareable_metrics``): sem
linhas individuais, sem ids, sem mínimo/máximo, com grupos pequenos suprimidos. Todo
texto vindo de dados ou de usuários passa por ``html.escape``.
"""




try:
    import plotly.graph_objects as go
    from plotly.offline import get_plotlyjs

    PLOTLY_AVAILABLE = True
except ImportError:  # ambiente sem plotly: o relatório sai sem gráficos
    PLOTLY_AVAILABLE = False

KIND_LABELS = {"numeric": "raw", "binned": "binada", "categorical": "categórica", "id": "ids"}
ACCENT = "#3b5bdb"
TEXT, MUTED, GRID = "#1d1d1f", "#86868b", "#ececec"
# Bins e categorias: paleta discreta, do mais claro ao mais escuro.
SEQUENTIAL = ["#dbe4ff", "#bac8ff", "#91a7ff", "#748ffc", "#5c7cfa", "#4c6ef5", "#4263eb", "#3b5bdb",
              "#364fc7", "#2b3f9e", "#22327d", "#1a2660"]

STYLE = """
  :root { --bg: #f6f6f4; --surface: #fff; --text: #1d1d1f; --muted: #86868b; --line: #e8e8e6;
          --accent: #3b5bdb; }
  * { box-sizing: border-box; }
  body { margin: 0; background: var(--bg); color: var(--text); -webkit-font-smoothing: antialiased;
         font: 14px/1.5 -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, Arial, sans-serif; }
  .wrap { max-width: 1180px; margin: 0 auto; padding: 48px 32px 64px; }
  .eyebrow { text-transform: uppercase; letter-spacing: .08em; font-size: 11px; color: var(--muted); }
  h1 { font-size: 30px; font-weight: 600; letter-spacing: -.02em; margin: 4px 0 6px; }
  h2 { font-size: 15px; font-weight: 600; margin: 0 0 16px; }
  .meta { color: var(--muted); font-size: 13px; }
  .kpis { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin: 32px 0 20px; }
  .kpi { background: var(--surface); border: 1px solid var(--line); border-radius: 22px; padding: 20px 24px;
         box-shadow: 0 1px 2px rgba(0,0,0,.03); }
  .kpi .label { font-size: 12px; color: var(--muted); }
  .kpi .value { font-size: 28px; font-weight: 600; letter-spacing: -.02em; margin-top: 2px; }
  .card { background: var(--surface); border: 1px solid var(--line); border-radius: 24px; padding: 28px 32px;
          margin-bottom: 20px; box-shadow: 0 1px 2px rgba(0,0,0,.03), 0 8px 24px rgba(0,0,0,.03); }
  table { border-collapse: collapse; width: 100%; font-size: 13px; }
  th { text-align: left; font-weight: 500; color: var(--muted); font-size: 12px; padding: 0 12px 10px 0;
       border-bottom: 1px solid var(--line); }
  td { padding: 11px 12px 11px 0; border-bottom: 1px solid var(--line); vertical-align: middle; }
  tr:last-child td { border-bottom: 0; }
  tr.link { cursor: pointer; } tr.link:hover td { background: #fafafa; }
  .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 8px; }
  .tag { display: inline-block; font-size: 11px; color: var(--muted); border: 1px solid var(--line);
         border-radius: 999px; padding: 1px 8px; }
  .rule { margin-right: 10px; font-family: ui-monospace, SFMono-Regular, Consolas, monospace; font-size: 12px; color: #515154; }
  .ok { color: var(--muted); }
  .legend { display: flex; gap: 18px; font-size: 12px; color: var(--muted); margin: -6px 0 16px; }
  .heat { overflow-x: auto; }
  .heat table { width: auto; }
  .heat td, .heat th { border: 0; padding: 2px; }
  .heat th.safra { font-size: 10px; font-weight: 400; writing-mode: vertical-rl; transform: rotate(180deg);
                   padding-bottom: 6px; height: 64px; }
  .heat td.name { padding-right: 18px; white-space: nowrap; cursor: pointer; }
  .heat td.name:hover { color: var(--accent); }
  .heat td.cell div { width: 22px; height: 22px; border-radius: 7px; }
  .selector { position: sticky; top: 0; z-index: 5; background: rgba(246,246,244,.88);
              backdrop-filter: blur(12px); -webkit-backdrop-filter: blur(12px); padding: 12px 0;
              margin: 0 0 12px; }
  .pills { display: flex; flex-wrap: wrap; gap: 8px; }
  .pill { border: 1px solid var(--line); background: var(--surface); color: var(--text); border-radius: 999px;
          padding: 6px 14px; font: inherit; font-size: 13px; cursor: pointer; }
  .pill:hover { border-color: #c9c9c9; }
  .pill.active { background: var(--text); border-color: var(--text); color: #fff; }
  .panel { display: none; }
  .panel.active { display: block; }
  .panel-head { display: flex; align-items: baseline; gap: 12px; margin-bottom: 8px; }
  .panel-head h3 { font-size: 20px; font-weight: 600; letter-spacing: -.01em; margin: 0; }
  .charts { display: grid; grid-template-columns: repeat(auto-fit, minmax(480px, 1fr)); gap: 8px 28px; }
  .note { border-left: 2px solid #e3a21a; padding: 4px 0 4px 12px; margin: 10px 0; font-size: 13px; }
  .note .who { color: var(--muted); }
  details { margin-top: 8px; }
  summary { cursor: pointer; color: var(--muted); font-size: 13px; }
  .facts td:first-child { color: var(--muted); width: 200px; }
  pre { background: #fafafa; border: 1px solid var(--line); border-radius: 14px; padding: 14px; font-size: 12px;
        overflow-x: auto; }
  .muted { color: var(--muted); font-size: 12px; }
  footer { margin-top: 28px; }
  @media (max-width: 760px) { .kpis { grid-template-columns: repeat(2, 1fr); } .charts { grid-template-columns: 1fr; } }
"""


def _e(value) -> str:
    """Texto seguro para HTML (nulos viram vazio)."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return ""
    return html.escape(str(value))


# ---------------------------------------------------------------------------
# Gráficos (só são chamados com plotly disponível)
# ---------------------------------------------------------------------------

def _fig_json(fig, title: str) -> str:
    """Aplica o estilo comum e devolve o JSON da figura, seguro para ir dentro de <script>."""
    fig.update_layout(
        title={"text": title, "x": 0, "xanchor": "left", "font": {"size": 13, "color": TEXT}},
        template="plotly_white", height=300, margin={"t": 40, "l": 44, "r": 8, "b": 36},
        font={"family": "-apple-system, Segoe UI, Inter, Roboto, Arial, sans-serif", "size": 11, "color": MUTED},
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", hovermode="x unified",
        legend={"orientation": "h", "y": -0.18, "x": 0, "font": {"size": 11}},
    )
    fig.update_xaxes(showgrid=False, linecolor=GRID, tickfont={"size": 10})
    fig.update_yaxes(gridcolor=GRID, zeroline=False, tickfont={"size": 10})
    return fig.to_json().replace("</", "<\\/")  # o JSON vai dentro de <script>: nunca fechar a tag


def _series(df: pd.DataFrame) -> list:
    """Uma série por foto (modo fotos) ou uma série única (modo safras), com a cor de cada uma.

    A foto mais recente (ou a série única) recebe a cor de destaque; as anteriores, tons de cinza.
    """
    if df["snapshot"].isna().all():
        return [(None, df, ACCENT)]
    groups = list(df.groupby("snapshot"))
    greys = ["#d2d2d7", "#aeaeb2", "#8e8e93", "#636366"][-(len(groups) - 1):] if len(groups) > 1 else []
    return [(snapshot, group, color) for (snapshot, group), color in zip(groups, [*greys, ACCENT])]


def _latest(df: pd.DataFrame) -> pd.DataFrame:
    """Linhas da foto mais recente (modo fotos) ou todas (modo safras)."""
    if df["snapshot"].isna().all():
        return df
    return df[df["snapshot"] == df["snapshot"].max()]


def _series_name(snapshot, fallback: str) -> str:
    return f"foto {snapshot}" if snapshot else fallback


def _psi_chart(semaforo: pd.DataFrame, feature: str, limits: tuple) -> str:
    fig = go.Figure()
    rows = semaforo[(semaforo["feature"] == feature) & semaforo["psi"].notna()].sort_values("safra")
    for kind, by_kind in rows.groupby("feature_kind"):
        dash = "dot" if kind == "binned" and rows["feature_kind"].nunique() > 1 else "solid"
        for snapshot, group, color in _series(by_kind):
            fig.add_trace(go.Scatter(
                x=group["safra"], y=group["psi"], mode="lines+markers",
                name=KIND_LABELS[kind] + (f" · foto {snapshot}" if snapshot else ""),
                line={"color": color, "width": 2, "dash": dash}, marker={"size": 5},
            ))
    for value, color in zip(limits, (COLORS["amarelo"], COLORS["vermelho"])):
        fig.add_hline(y=value, line_dash="dash", line_width=1, line_color=color)
    fig.update_yaxes(rangemode="tozero")
    return _fig_json(fig, "PSI contra a referência")


def _box_chart(metrics: pd.DataFrame, feature: str) -> str:
    stats = metrics[(metrics["feature"] == feature) & (metrics["feature_kind"] == "numeric") & metrics["bin"].isna()]
    wide = stats.pivot_table(index=["safra", "snapshot"], columns="metric", values="value", dropna=False)
    wide = wide.reset_index().sort_values("safra")
    fig = go.Figure()
    for snapshot, group, color in _series(wide):
        fig.add_trace(go.Box(
            x=group["safra"], q1=group["p25"], median=group["p50"], q3=group["p75"],
            lowerfence=group["p5"], upperfence=group["p95"], mean=group["mean"],
            name=_series_name(snapshot, feature), marker_color=color, line={"width": 1},
        ))
    fig.update_layout(boxmode="group", boxgap=0.35, boxgroupgap=0.1)
    return _fig_json(fig, "Distribuição por safra (p5, p25, mediana, p75, p95)")


def _null_chart(metrics: pd.DataFrame, feature: str) -> str:
    rows = metrics[(metrics["feature"] == feature) & (metrics["feature_kind"] == "numeric")
                   & metrics["bin"].isna() & (metrics["metric"] == "null_pct")].sort_values("safra")
    fig = go.Figure()
    for snapshot, group, color in _series(rows):
        fig.add_trace(go.Scatter(x=group["safra"], y=group["value"], mode="lines+markers",
                                 name=_series_name(snapshot, feature), line={"color": color, "width": 2},
                                 marker={"size": 5}))
    top = rows["value"].max()
    # Sem nulos, o eixo iria de -100% a 100%: fixa uma faixa pequena a partir de zero.
    fig.update_yaxes(tickformat=".0%", range=[0, 0.05] if not top or pd.isna(top) else None, rangemode="tozero")
    return _fig_json(fig, "% de nulos")


def _share_chart(metrics: pd.DataFrame, feature: str, kind: str) -> str:
    rows = _latest(metrics[(metrics["feature"] == feature) & (metrics["feature_kind"] == kind)
                           & (metrics["metric"] == "share")]).sort_values(["bin", "safra"])
    fig = go.Figure()
    bins = list(rows.groupby("bin"))
    palette = SEQUENTIAL[:: max(1, len(SEQUENTIAL) // max(1, len(bins)))] if bins else []
    for i, (bin_, group) in enumerate(bins):
        fig.add_trace(go.Bar(x=group["safra"], y=group["value"], name=str(bin_),
                             marker_color=palette[i % len(palette)], marker_line_width=0))
    fig.update_layout(barmode="stack", bargap=0.35)
    fig.update_yaxes(tickformat=".0%")
    return _fig_json(fig, f"Distribuição por {'bin' if kind == 'binned' else 'categoria'} (foto mais recente)")


def _bin_mean_chart(metrics: pd.DataFrame, feature: str) -> str:
    rows = _latest(metrics[(metrics["feature"] == feature) & (metrics["feature_kind"] == "binned")
                           & (metrics["metric"] == "mean_raw_in_bin")]).sort_values(["bin", "safra"])
    fig = go.Figure()
    bins = list(rows.groupby("bin"))
    palette = SEQUENTIAL[:: max(1, len(SEQUENTIAL) // max(1, len(bins)))] if bins else []
    for i, (bin_, group) in enumerate(bins):
        fig.add_trace(go.Scatter(x=group["safra"], y=group["value"], mode="lines+markers", name=str(bin_),
                                 line={"color": palette[i % len(palette)], "width": 2}, marker={"size": 4}))
    return _fig_json(fig, "Média da raw dentro de cada bin (de-para, foto mais recente)")


def _feature_charts(metrics: pd.DataFrame, semaforo: pd.DataFrame, feature: str, thresholds: dict) -> list:
    """Gráficos de uma feature, conforme as análises que ela tem (raw, binada, categórica)."""
    kinds = set(semaforo.loc[semaforo["feature"] == feature, "feature_kind"])
    limits = {**thresholds["default"], **thresholds.get(feature, {})}.get("psi", (0.10, 0.25))
    charts = []
    if kinds - {"id"}:
        charts.append(_psi_chart(semaforo, feature, limits))
    if "numeric" in kinds:
        charts += [_box_chart(metrics, feature), _null_chart(metrics, feature)]
    if "binned" in kinds:
        charts += [_share_chart(metrics, feature, "binned"), _bin_mean_chart(metrics, feature)]
    if "categorical" in kinds:
        charts.append(_share_chart(metrics, feature, "categorical"))
    return charts


# ---------------------------------------------------------------------------
# Blocos do HTML
# ---------------------------------------------------------------------------

def _dot(color: str, label: bool = True) -> str:
    return f'<span class="dot" style="background: {COLORS[color]}"></span>' + (_e(color) if label else "")


def _feature_status(semaforo: pd.DataFrame) -> pd.DataFrame:
    """Pior cor de cada feature e análise na foto mais recente, com safras afetadas e regras."""
    rows = []
    for (feature, kind), group in _latest(semaforo).groupby(["feature", "feature_kind"]):
        flagged = group[group["cor"].isin(["amarelo", "vermelho"])]
        rules = sorted({r.split(">=")[0] for t in flagged["triggered_by"].dropna() for r in t.split("; ") if r})
        rows.append({"feature": feature, "feature_kind": kind, "cor": worst(group["cor"]), "bin_col": group["bin_col"].dropna().max(),
                     "safras": sorted(flagged["safra"]), "total": group["safra"].nunique(), "rules": rules,
                     "reference": ", ".join(sorted(set(flagged["reference_value"].dropna())))})
    return pd.DataFrame(rows, columns=["feature", "feature_kind", "cor", "bin_col", "safras", "total", "rules",
                                       "reference"])


def _kpis(status: pd.DataFrame, run: dict) -> str:
    def card(label, value):
        return f'<div class="kpi"><div class="label">{label}</div><div class="value">{value}</div></div>'

    columns = status["feature"].nunique()
    by_feature = status.groupby("feature")["cor"].agg(worst)
    red, yellow = int((by_feature == "vermelho").sum()), int((by_feature == "amarelo").sum())
    rows = f"{run['rows_in']:,}".replace(",", ".")
    return ('<div class="kpis">' + card("Colunas monitoradas", columns)
            + card(f'{_dot("vermelho", False)}Em vermelho', red) + card(f'{_dot("amarelo", False)}Em amarelo', yellow)
            + card("Linhas lidas", rows) + "</div>")


def _safra_span(safras: list, total: int) -> str:
    if not safras:
        return ""
    if len(safras) == total and total > 1:
        return f"todas ({total})"
    if len(safras) <= 3:
        return ", ".join(safras)
    return f"{len(safras)} de {total} ({safras[0]} a {safras[-1]})"


def _alerts_section(status: pd.DataFrame, snapshots_mode: bool, panel_ids: dict) -> str:
    title = "O que mudou na foto mais recente" if snapshots_mode else "Alertas"
    flagged = status[status["cor"].isin(["amarelo", "vermelho"])].copy()
    if flagged.empty:
        return f'<section class="card"><h2>{title}</h2><p class="ok">Nenhuma feature em amarelo ou vermelho.</p></section>'
    flagged["sev"] = flagged["cor"].map(SEVERITY)
    rows = []
    for a in flagged.sort_values(["sev", "feature"], ascending=[False, True]).to_dict("records"):
        pair = f' <span class="muted">/ {_e(a["bin_col"])}</span>' if _e(a.get("bin_col")) else ""
        target = panel_ids.get(a["feature"])
        attrs = f' class="link" data-panel="{target}"' if target is not None else ""
        rules = " ".join(f'<span class="rule">{_e(r)}</span>' for r in a["rules"])
        rows.append(
            f"<tr{attrs}><td>{_dot(a['cor'])}</td><td><b>{_e(a['feature'])}</b>{pair}</td>"
            f'<td><span class="tag">{_e(KIND_LABELS[a["feature_kind"]])}</span></td>'
            f"<td>{_e(_safra_span(a['safras'], a['total']))}</td><td>{rules}</td><td>{_e(a['reference'])}</td></tr>"
        )
    header = ("<tr><th>Cor</th><th>Feature</th><th>Análise</th><th>Safras afetadas</th><th>Regras</th>"
              "<th>Referência</th></tr>")
    return f'<section class="card"><h2>{title}</h2><table>{header}{"".join(rows)}</table></section>'


def _pct(value) -> str:
    return "" if value is None or pd.isna(value) else f"{value:.1%}".replace(".", ",")


def _ids_section(semaforo: pd.DataFrame, snapshots_mode: bool) -> str:
    """Ids que sumiram e surgiram por período (só contagens relativas; nenhum id aparece)."""
    ids = _latest(semaforo[(semaforo["feature_kind"] == "id") & semaforo["reference_value"].notna()])
    if ids.empty:
        return ""
    has_state = ids["ids_lost_justified_pct"].notna().any()
    head = ["Cor", "Safra"] + (["Foto"] if snapshots_mode else []) + ["Referência", "Sumiram"]
    head += ["Com mudança de estado", "Sem justificativa"] if has_state else []
    head += ["Novos"]
    rows = []
    for r in ids.sort_values("safra").to_dict("records"):
        cells = [_dot(r["cor"]), _e(r["safra"])] + ([_e(r["snapshot"])] if snapshots_mode else [])
        cells += [_e(r["reference_value"]), _pct(r["ids_lost_pct"])]
        if has_state:
            cells += [_pct(r["ids_lost_justified_pct"]), f"<b>{_pct(r['ids_lost_unjustified_pct'])}</b>"]
        cells.append(_pct(r["ids_new_pct"]))
        rows.append("<tr>" + "".join(f"<td>{c}</td>" for c in cells) + "</tr>")
    header = "<tr>" + "".join(f"<th>{h}</th>" for h in head) + "</tr>"
    hint = ("Percentuais sobre os ids do período de referência. Com mudança de estado: o valor de "
            "alguma coluna de estado mudou antes da saída." if has_state
            else "Percentuais sobre os ids do período de referência.")
    return (f'<section class="card"><h2>Ids que sumiram e surgiram</h2><table>{header}{"".join(rows)}</table>'
            f'<p class="muted">{hint} Os valores dos ids nunca aparecem neste relatório.</p></section>')


def _grid_section(semaforo: pd.DataFrame, panel_ids: dict) -> str:
    """Grade feature x safra com a cor da foto mais recente de cada safra."""
    latest = semaforo.sort_values("snapshot").groupby(["feature", "feature_kind", "safra"], dropna=False).tail(1)
    safras = sorted(latest["safra"].unique())
    legend = "".join(f"<span>{_dot(name)}</span>" for name in COLORS)
    header = '<tr><th></th><th></th>' + "".join(f'<th class="safra">{_e(s)}</th>' for s in safras) + "</tr>"
    rows = []
    for (feature, kind), group in latest.groupby(["feature", "feature_kind"]):
        by_safra = group.set_index("safra")
        cells = []
        for s in safras:
            if s not in by_safra.index:
                cells.append('<td class="cell"><div></div></td>')
                continue
            cor, rule = by_safra.at[s, "cor"], by_safra.at[s, "triggered_by"]
            tip = f"{s} · {_e(rule) or _e(cor)}"
            cells.append(f'<td class="cell"><div style="background: {COLORS[cor]}" title="{tip}"></div></td>')
        target = panel_ids.get(feature)
        attrs = f' data-panel="{target}"' if target is not None else ""
        rows.append(f'<tr><td class="name"{attrs}>{_e(feature)}</td>'
                    f'<td><span class="tag">{_e(KIND_LABELS[kind])}</span></td>{"".join(cells)}</tr>')
    return (f'<section class="card"><h2>Semáforo por feature e safra</h2><div class="legend">{legend}</div>'
            f'<div class="heat"><table>{header}{"".join(rows)}</table></div></section>')


def _notes(observations: pd.DataFrame) -> str:
    items = []
    for n in observations.to_dict("records"):
        where = _e(n.get("safra")) or "todas as safras"
        if n.get("snapshot"):
            where += f" · foto {_e(n['snapshot'])}"
        items.append(f'<div class="note"><b>{where}</b> · {_e(n["text"])} <span class="who">· {_e(n["author"])}</span></div>')
    return "".join(items)


def _feature_panels(metrics, semaforo, observations, thresholds, features: list) -> tuple:
    """Um painel por feature (só o selecionado fica visível).

    Returns:
        ``(html, figuras)``: as figuras vão num único bloco JSON e são desenhadas sob demanda.
    """
    panels, figures = [], []
    for i, feature in enumerate(features):
        bin_col = semaforo.loc[semaforo["feature"] == feature, "bin_col"].dropna()
        pair = f'<span class="muted">binada: {_e(bin_col.iloc[0])}</span>' if len(bin_col) else ""
        notes = _notes(observations[observations["feature"] == feature])
        if PLOTLY_AVAILABLE:
            blocks = []
            for chart in _feature_charts(metrics, semaforo, feature, thresholds):
                blocks.append(f'<div class="chart" data-fig="{len(figures)}"></div>')
                figures.append(chart)
            body = f'<div class="charts">{"".join(blocks)}</div>'
        else:
            body = '<p class="muted">Gráficos indisponíveis: a biblioteca plotly não está instalada.</p>'
        panels.append(f'<section class="card panel" id="panel-{i}"><div class="panel-head"><h3>{_e(feature)}</h3>'
                      f"{pair}</div>{notes}{body}</section>")
    return "".join(panels), figures


def _selector(features: list, status: pd.DataFrame) -> str:
    """Barra de seleção: "Visão geral" e, em seguida, cada feature com a sua pior cor."""
    worst_by_feature = status.groupby("feature")["cor"].agg(worst)
    pills = ['<button class="pill" data-panel="overview">Visão geral</button>']
    for i, feature in enumerate(features):
        cor = worst_by_feature.get(feature, "sem_referencia")
        pills.append(f'<button class="pill" data-panel="{i}">{_dot(cor, False)}{_e(feature)}</button>')
    return f'<nav class="selector" id="selector"><div class="pills">{"".join(pills)}</div></nav>'


# Troca de painel; o desenho dos gráficos é acrescentado só quando há plotly.
SELECT_JS = """
function selectPanel(i, scroll) {
  document.querySelectorAll('.panel').forEach(p => p.classList.toggle('active', p.id === 'panel-' + i));
  document.querySelectorAll('.pill').forEach(b => b.classList.toggle('active', b.dataset.panel === String(i)));
  if (window.drawPanel) drawPanel(i);
  if (scroll) document.getElementById('selector').scrollIntoView({behavior: 'smooth'});
}
document.querySelectorAll('[data-panel]').forEach(el =>
  el.addEventListener('click', () => selectPanel(el.dataset.panel, !el.classList.contains('pill'))));
"""

DRAW_JS = """
function drawPanel(i) {
  document.querySelectorAll('#panel-' + i + ' .chart:not(.drawn)').forEach(div => {
    const f = FIGURES[div.dataset.fig];
    Plotly.newPlot(div, f.data, f.layout, {displayModeBar: false, responsive: true});
    div.classList.add('drawn');
  });
}
"""


def render_report(
    run_info: dict,
    metrics: pd.DataFrame,
    semaforo: pd.DataFrame,
    observations: pd.DataFrame,
    thresholds: dict,
) -> str:
    """Monta o HTML do relatório.

    Args:
        run_info: dados da execução (monitor, modo, fonte, versão, referência...).
        metrics: métricas já suprimidas e sem mínimo/máximo.
        semaforo: comparações classificadas.
        observations: anotações do monitor.
        thresholds: limites validados (para as linhas de corte dos gráficos).
    """
    metrics, semaforo, observations = clean(metrics), clean(semaforo), clean(observations)
    snapshots_mode = run_info["mode"] == "snapshots"
    status = _feature_status(semaforo)

    # Ordem do seletor: features com alerta primeiro.
    charted = status[status["feature_kind"] != "id"].assign(sev=lambda d: d["cor"].map(SEVERITY))
    features = list(charted.groupby("feature")["sev"].max().sort_values(ascending=False, kind="stable").index)
    panel_ids = {feature: i for i, feature in enumerate(features)}
    feature_html, figures = _feature_panels(metrics, semaforo, observations, thresholds, features)

    general = observations[observations["feature"].isna()]
    general_section = (f'<section class="card"><h2>Observações gerais</h2>{_notes(general)}</section>'
                       if len(general) else "")
    mode = "fotos empilhadas" if snapshots_mode else "safras"
    params_json = json.dumps(run_info.get("params", {}), ensure_ascii=False, indent=2)
    version = run_info.get("source_delta_version")
    facts = [
        ("Fonte", run_info["source"]),
        ("Versão Delta da fonte", version if version is not None else "não disponível (entrada em DataFrame)"),
        ("Run id", run_info["run_id"]),
        ("Versão do código", run_info["code_version"]),
    ]
    facts_rows = "".join(f"<tr><td>{_e(k)}</td><td>{_e(v)}</td></tr>" for k, v in facts)

    scripts = SELECT_JS
    plotly_js = ""
    if PLOTLY_AVAILABLE:
        plotly_js = f"<script>{get_plotlyjs()}</script>"
        scripts = f"const FIGURES = [{','.join(figures)}];\n{DRAW_JS}\n{SELECT_JS}"
    # report.html#<feature> abre direto na feature (útil para compartilhar um link).
    scripts += """
const wanted = decodeURIComponent(location.hash.slice(1));
const pill = [...document.querySelectorAll('.pill')].find(b => b.textContent.trim() === wanted);
selectPanel(pill ? pill.dataset.panel : 'overview', false);"""

    return f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Data Drift Monitoring · {_e(run_info["monitor_name"])}</title>
{plotly_js}
<style>{STYLE}</style>
</head>
<body>
<div class="wrap">
<header>
  <div class="eyebrow">Data Drift Monitoring</div>
  <h1>{_e(run_info["monitor_name"])}</h1>
  <div class="meta">Modo {mode} · referência: {_e(run_info["reference"])} · execução {_e(str(run_info["run_ts"])[:19])}</div>
</header>
{_kpis(status, run_info)}
{_selector(features, status)}
<div class="panel" id="panel-overview">
{_alerts_section(status, snapshots_mode, panel_ids)}
{_grid_section(semaforo, panel_ids)}
{_ids_section(semaforo, snapshots_mode)}
{general_section}
</div>
{feature_html}
<footer>
  <details><summary>Detalhes da execução</summary>
    <table class="facts">{facts_rows}</table>
    <pre>{_e(params_json)}</pre>
  </details>
  <p class="muted">Relatório gerado a partir de agregados. Não contém valores individuais, ids, mínimos ou
  máximos; grupos com menos de {_e(run_info["min_group_size"])} registros aparecem suprimidos.</p>
</footer>
</div>
<script>{scripts}</script>
</body>
</html>
"""

# ============================================================================
# drift_monitor/api.py
# ============================================================================

"""Funções públicas: ``monitor_snapshots``, ``monitor_safras`` e ``add_observation``.

Os dois modos executam o mesmo fluxo (``_run``); muda apenas o eixo comparado:

* ``monitor_snapshots``: cada foto contra a foto de referência **da mesma safra**;
* ``monitor_safras``: cada safra contra a safra de referência (uma única foto).
"""




MONITOR_NAME = re.compile(r"^[A-Za-z0-9_\-]+$")
MAX_CATEGORIES = 30


@dataclass
class MonitorResult:
    """Resultado de uma execução.

    Attributes:
        run_id: identificador da execução (também gravado nas tabelas).
        metrics: estatísticas descritivas (agregadas, já com supressão).
        semaforo: comparações com a referência e cores.
        report_path: pasta com ``report.html`` e CSVs, se ``output_dir`` foi informado.
    """

    run_id: str
    metrics: pd.DataFrame
    semaforo: pd.DataFrame
    report_path: str | None


def monitor_snapshots(
    df: DataFrame | str,
    monitor_name: str,
    safra_col: str,
    snapshot_col: str,
    features: list[str] = (),
    *,
    binned: dict[str, str] | None = None,
    categorical: list[str] = (),
    id_col: str | None = None,
    state_cols: list[str] = (),
    sensitive_cols: list[str] = (),
    reference: str = "previous",
    thresholds: dict | None = None,
    min_group_size: int = 20,
    output_catalog: str | None = None,
    output_schema: str | None = None,
    table_prefix: str | None = None,
    output_tables: dict[str, str] | None = None,
    output_dir: str | None = None,
    local_tables_dir: str | None = None,
) -> MonitorResult:
    """Detecta alterações entre fotos empilhadas da mesma safra (uso principal).

    Args:
        df: DataFrame Spark ou nome da tabela (recomendado: grava a versão Delta).
        monitor_name: nome do monitor (letras, números, ``_`` e ``-``).
        safra_col: coluna de safra.
        snapshot_col: coluna com a data da foto.
        features: features numéricas (raw).
        binned: de-para raw -> coluna binada. As raws entram em ``features`` automaticamente.
        categorical: colunas categóricas (no máximo 30 categorias cada).
        id_col: coluna de id. Pode ser uma coluna sensível (ex.: documento): é usada apenas
            dentro do Spark para contar duplicados e ids que sumiram ou surgiram entre o
            período de referência e o atual. Nenhum valor de id é gravado ou exibido.
        state_cols: colunas de estado (qualquer tipo). Um id que sumiu é considerado
            **com justificativa** se o valor de alguma delas mudou no histórico do id
            (ex.: um código de situação que passou de 3 para 7). Exige ``id_col``. Como o
            id, essas colunas só entram nas contagens e nunca são gravadas.
        sensitive_cols: colunas sensíveis da tabela, além da regra padrão (``sensitive_columns``).
        reference: ``"previous"`` (padrão, foto anterior), ``"first"`` ou uma data de foto.
        thresholds: limites do semáforo (ver ``traffic_light``).
        min_group_size: grupos menores que isso são suprimidos nas saídas.
        output_catalog, output_schema, table_prefix: destino das tabelas Delta (juntos):
            ``<output_catalog>.<output_schema>.<table_prefix>_<tabela>``.
        output_tables: nome completo (``catalogo.esquema.tabela``) de tabelas específicas,
            que substitui o padrão acima. Ex.: ``{"observations": "risco.governanca.drift_obs"}``.
            Sem ``output_catalog``/``output_schema``/``table_prefix``, informe as quatro
            tabelas (``runs``, ``metrics``, ``semaforo``, ``observations``).
        output_dir: pasta onde ``report.html`` e os CSVs são gravados.
        local_tables_dir: **somente para testes locais**. Grava as quatro tabelas como
            Parquet em ``<local_tables_dir>/<nome completo da tabela>/`` em vez de tabelas
            Delta. Exige o destino das tabelas.
    """
    return _run(**locals(), mode="snapshots")


def monitor_safras(
    df: DataFrame | str,
    monitor_name: str,
    safra_col: str,
    features: list[str] = (),
    *,
    binned: dict[str, str] | None = None,
    categorical: list[str] = (),
    id_col: str | None = None,
    state_cols: list[str] = (),
    sensitive_cols: list[str] = (),
    reference: str = "previous",
    thresholds: dict | None = None,
    min_group_size: int = 20,
    output_catalog: str | None = None,
    output_schema: str | None = None,
    table_prefix: str | None = None,
    output_tables: dict[str, str] | None = None,
    output_dir: str | None = None,
    local_tables_dir: str | None = None,
) -> MonitorResult:
    """Analisa a evolução das features ao longo das safras (uma única foto).

    Os parâmetros são os mesmos de ``monitor_snapshots``, sem ``snapshot_col``.
    ``reference`` aceita ``"previous"`` (safra anterior), ``"first"`` ou uma safra.
    """
    return _run(**locals(), snapshot_col=None, mode="safras")


def add_observation(
    text: str,
    author: str,
    monitor_name: str,
    output_catalog: str | None = None,
    output_schema: str | None = None,
    table_prefix: str | None = None,
    feature: str | None = None,
    safra: str | None = None,
    snapshot: str | None = None,
    local_tables_dir: str | None = None,
    output_tables: dict[str, str] | None = None,
) -> None:
    """Registra uma observação (evento histórico) que ajuda a explicar um drift.

    O destino segue as mesmas regras de ``monitor_snapshots``: use os mesmos
    ``output_catalog``, ``output_schema``, ``table_prefix`` e ``output_tables`` do monitor,
    para que a observação apareça no relatório. ``local_tables_dir`` é o modo de teste.
    """
    spark = SparkSession.getActiveSession()
    names = table_names(output_catalog, output_schema, table_prefix, output_tables)
    if not names:
        raise ValueError("Informe o destino das tabelas (output_catalog, output_schema e table_prefix, "
                         "ou output_tables).")
    ensure_tables(spark, names, local_tables_dir)
    row = pd.DataFrame([{
        "observation_id": str(uuid.uuid4()), "created_ts": _utc_now(), "monitor_name": monitor_name,
        "feature": feature, "safra": safra, "snapshot": snapshot, "text": text, "author": author,
    }])
    append_table(spark, row, "observations", names, local_tables_dir)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _validate_columns(columns: list[str], p: dict) -> None:
    """Valida nomes, existência das colunas e colunas sensíveis antes de qualquer cálculo."""
    if not MONITOR_NAME.match(p["monitor_name"]):
        raise ValueError("monitor_name inválido: use letras, números, '_' ou '-'.")
    used = [p["safra_col"], *p["features"], *p["binned"].values(), *p["categorical"]]
    if p["snapshot_col"]:
        used.append(p["snapshot_col"])
    # id_col e state_cols só participam de contagens (nunca são gravados nem exibidos).
    counted = ([p["id_col"]] if p["id_col"] else []) + p["state_cols"]
    missing = [c for c in used + counted if c not in columns]
    if missing:
        raise ValueError(f"Colunas inexistentes na tabela: {missing}.")
    if p["state_cols"] and not p["id_col"]:
        raise ValueError("state_cols exige id_col.")
    exposed = [c for c in counted if c in used]
    if exposed:
        raise ValueError(f"{exposed} não pode ser feature nem coluna de safra/foto: id_col e state_cols "
                         "servem apenas para contagens e seus valores nunca podem aparecer nas saídas.")
    # A regra de colunas sensíveis vale para tudo o que vira estatística nas saídas.
    sensitive = set(find_sensitive(columns, p["sensitive_cols"]))
    blocked = [c for c in used if c in sensitive]
    if blocked:
        raise ValueError(f"Colunas sensíveis não podem ser analisadas: {blocked}. Remova-as da chamada.")


def _validate_data(work: DataFrame, points: pd.DataFrame, p: dict, axis: str) -> None:
    """Validações que precisam olhar os dados (já agregados)."""
    if p["categorical"]:
        counts = work.agg(*[F.countDistinct(c).alias(c) for c in p["categorical"]]).first().asDict()
        too_many = {c: n for c, n in counts.items() if n > MAX_CATEGORIES}
        if too_many:
            raise ValueError(f"Categóricas com mais de {MAX_CATEGORIES} categorias: {too_many}. Use uma coluna binada.")
    if p["reference"] not in ("previous", "first") and p["reference"] not in set(points[axis]):
        raise ValueError(f"reference='{p['reference']}' não existe na coluna do eixo ({axis}).")


def _run(**p) -> MonitorResult:
    """Fluxo comum: valida, perfila, compara, classifica, grava e gera o relatório."""
    p["binned"] = dict(p["binned"] or {})
    p["features"] = list(dict.fromkeys([*p["features"], *p["binned"]]))
    p["categorical"], p["sensitive_cols"] = list(p["categorical"]), list(p["sensitive_cols"])
    p["state_cols"] = list(p["state_cols"])
    thresholds = validate_thresholds(p["thresholds"])
    names = table_names(p["output_catalog"], p["output_schema"], p["table_prefix"], p["output_tables"])
    local_dir = p["local_tables_dir"]
    if local_dir and not names:
        raise ValueError("local_tables_dir exige o destino das tabelas (output_catalog, output_schema "
                         "e table_prefix, ou output_tables).")

    source = p["df"] if isinstance(p["df"], str) else None
    df = SparkSession.getActiveSession().table(source) if source else p["df"]
    spark = df.sparkSession
    _validate_columns(df.columns, p)

    # Só as colunas declaradas seguem adiante: colunas sensíveis ficam de fora já aqui.
    snapshot = F.col(p["snapshot_col"]).cast("string") if p["snapshot_col"] else F.lit(None).cast("string")
    kept = [*p["features"], *p["binned"].values(), *p["categorical"]] + ([p["id_col"]] if p["id_col"] else [])
    kept += p["state_cols"]
    work = df.select(
        F.col(p["safra_col"]).cast("string").alias("safra"), snapshot.alias("snapshot"), *dict.fromkeys(kept)
    ).cache()
    axis = "snapshot" if p["mode"] == "snapshots" else "safra"
    try:
        points = work.select(*KEYS).distinct().toPandas()
        _validate_data(work, points, p, axis)
        run_id, run_ts = str(uuid.uuid4()), _utc_now()

        edges = decile_edges(work, p["features"], axis)
        metrics = profile(work, p["features"], p["binned"], p["categorical"], p["id_col"], edges)
        refs = reference_map(points, axis, p["reference"])
        comparison = compare(metrics, refs)
        if p["id_col"]:
            churn = id_churn(spark, work, p["id_col"], refs, axis, p["state_cols"]).assign(feature_kind="id")
            comparison = comparison.drop(columns=ID_COLUMNS).merge(churn, on=KEYS + ["feature_kind"], how="left")
        semaforo = classify(comparison, thresholds).assign(run_id=run_id, monitor_name=p["monitor_name"])
        metrics = suppress(metrics, p["min_group_size"]).assign(run_id=run_id, monitor_name=p["monitor_name"])
        run_info = _run_info(spark, p, source, run_id, run_ts, work.count())
    finally:
        work.unpersist()

    if names:
        ensure_tables(spark, names, local_dir)
        append_table(spark, metrics, "metrics", names, local_dir)
        append_table(spark, semaforo, "semaforo", names, local_dir)
        # por último: a linha em runs marca a execução como concluída
        append_table(spark, pd.DataFrame([run_info]), "runs", names, local_dir)

    report_path = None
    if p["output_dir"]:
        observations = read_observations(spark, names, p["monitor_name"], local_dir)
        html = render_report(
            {**run_info, "params": json.loads(run_info["params_json"]), "min_group_size": p["min_group_size"]},
            shareable_metrics(metrics), semaforo, observations, thresholds,
        )
        report_path = write_run_folder(p["output_dir"], p["monitor_name"], run_ts, run_id,
                                               metrics, semaforo, html)
    return MonitorResult(run_id, metrics, semaforo, report_path)


def _run_info(spark: SparkSession, p: dict, source: str | None, run_id: str, run_ts: datetime, rows_in: int) -> dict:
    """Linha da tabela ``runs``: parâmetros da chamada, sem nenhum valor de dado."""
    params = {k: v for k, v in p.items() if k not in ("df", "mode")}
    try:
        user = spark.sql("SELECT current_user() AS u").first()["u"]
    except Exception:  # runtimes sem current_user(): o usuário fica nulo
        user = None
    return {
        "run_id": run_id,
        "run_ts": run_ts,
        "monitor_name": p["monitor_name"],
        "mode": p["mode"],
        "source": source or "dataframe",
        "source_delta_version": source_delta_version(spark, source),
        "reference": p["reference"],
        "params_json": json.dumps(params, ensure_ascii=False, default=str),
        "code_version": __version__,
        "rows_in": rows_in,
        "run_user": user,
    }
