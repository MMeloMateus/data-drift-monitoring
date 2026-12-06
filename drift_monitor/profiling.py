"""Estatísticas descritivas por período, calculadas no Spark.

Só agregados saem do Spark: contagens, médias, quantis e distribuições. Nenhuma linha
individual, nenhum valor de id. A entrada já vem com as colunas ``safra`` e ``snapshot``
padronizadas como texto (``snapshot`` nulo no modo safras).

A saída é um ``pandas.DataFrame`` longo (uma linha por métrica) com as colunas
``PROFILE_COLUMNS``. A coluna ``n_group`` guarda quantos registros sustentam a linha,
usada depois na supressão de grupos pequenos.
"""

import pandas as pd
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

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
        (100.0 * (1 - F.count("x") / F.count(F.lit(1)))).alias("null_pct"),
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
