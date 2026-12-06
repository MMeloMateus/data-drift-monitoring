"""Comparação de cada período com a sua referência.

Trabalha sobre os agregados de ``profiling.profile`` (poucas linhas, em pandas). A única
exceção é ``id_churn``, que precisa dos ids e por isso roda no Spark; dele só saem
contagens.

Convenção: todas as colunas terminadas em ``_pct`` são frações (0,07 = 7%). ``null_pp``
é a variação do % de nulos em pontos percentuais.
"""

import math

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from drift_monitor.profiling import KEYS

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
