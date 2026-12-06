"""Funções públicas: ``monitor_snapshots``, ``monitor_safras`` e ``add_observation``.

Os dois modos executam o mesmo fluxo (``_run``); muda apenas o eixo comparado:

* ``monitor_snapshots``: cada foto contra a foto de referência **da mesma safra**;
* ``monitor_safras``: cada safra contra a safra de referência (uma única foto).
"""

import json
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from drift_monitor import __version__, storage
from drift_monitor.comparison import ID_COLUMNS, compare, id_churn, reference_map
from drift_monitor.profiling import KEYS, decile_edges, profile
from drift_monitor.report import render_report
from drift_monitor.sensitive_columns import find_sensitive
from drift_monitor.traffic_light import classify, validate_thresholds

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
    names = storage.table_names(output_catalog, output_schema, table_prefix, output_tables)
    if not names:
        raise ValueError("Informe o destino das tabelas (output_catalog, output_schema e table_prefix, "
                         "ou output_tables).")
    storage.ensure_tables(spark, names, local_tables_dir)
    row = pd.DataFrame([{
        "observation_id": str(uuid.uuid4()), "created_ts": _utc_now(), "monitor_name": monitor_name,
        "feature": feature, "safra": safra, "snapshot": snapshot, "text": text, "author": author,
    }])
    storage.append_table(spark, row, "observations", names, local_tables_dir)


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
    names = storage.table_names(p["output_catalog"], p["output_schema"], p["table_prefix"], p["output_tables"])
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
        metrics = storage.suppress(metrics, p["min_group_size"]).assign(run_id=run_id, monitor_name=p["monitor_name"])
        run_info = _run_info(spark, p, source, run_id, run_ts, work.count())
    finally:
        work.unpersist()

    if names:
        storage.ensure_tables(spark, names, local_dir)
        storage.append_table(spark, metrics, "metrics", names, local_dir)
        storage.append_table(spark, semaforo, "semaforo", names, local_dir)
        # por último: a linha em runs marca a execução como concluída
        storage.append_table(spark, pd.DataFrame([run_info]), "runs", names, local_dir)

    report_path = None
    if p["output_dir"]:
        observations = storage.read_observations(spark, names, p["monitor_name"], local_dir)
        html = render_report(
            {**run_info, "params": json.loads(run_info["params_json"]), "min_group_size": p["min_group_size"]},
            storage.shareable_metrics(metrics), semaforo, observations, thresholds,
        )
        report_path = storage.write_run_folder(p["output_dir"], p["monitor_name"], run_ts, run_id,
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
        "source_delta_version": storage.source_delta_version(spark, source),
        "reference": p["reference"],
        "params_json": json.dumps(params, ensure_ascii=False, default=str),
        "code_version": __version__,
        "rows_in": rows_in,
        "run_user": user,
    }
