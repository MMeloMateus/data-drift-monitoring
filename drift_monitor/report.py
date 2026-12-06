"""Relatório HTML autocontido (um único arquivo, plotly.js embutido, abre offline).

Privacidade: tudo o que entra aqui fica visível no "inspecionar elemento". Por isso a
função recebe **apenas agregados** já filtrados (``storage.shareable_metrics``): sem
linhas individuais, sem ids, sem mínimo/máximo, com grupos pequenos suprimidos.

``jinja2`` e ``plotly`` são opcionais: sem eles, ``REPORT_LIBS_AVAILABLE`` fica falso e o
monitoramento roda normalmente, apenas sem gerar o HTML (tabelas e CSVs continuam).
"""

import json
import os

import pandas as pd

from drift_monitor.comparison import clean

try:
    import plotly.graph_objects as go
    from jinja2 import Environment, FileSystemLoader, select_autoescape
    from plotly.offline import get_plotlyjs

    REPORT_LIBS_AVAILABLE = True
except ImportError:  # ambiente sem jinja2/plotly: o relatório HTML é pulado
    REPORT_LIBS_AVAILABLE = False

TEMPLATES = os.path.join(os.path.dirname(__file__), "templates")
COLORS = {"verde": "#2e7d32", "amarelo": "#f9a825", "vermelho": "#c62828", "sem_referencia": "#9e9e9e"}
KIND_LABELS = {"numeric": "raw", "binned": "binada", "categorical": "categórica", "id": "ids"}


def _fig_json(fig: go.Figure, title: str) -> str:
    fig.update_layout(title=title, template="plotly_white", height=360, margin={"t": 50, "l": 50, "r": 20, "b": 40})
    return fig.to_json().replace("</", "<\\/")  # o JSON vai dentro de <script>: nunca fechar a tag


def _series(df: pd.DataFrame) -> list[tuple[str | None, pd.DataFrame]]:
    """Uma série por foto (modo fotos) ou uma série única (modo safras)."""
    if df["snapshot"].isna().all():
        return [(None, df)]
    return [(snapshot, group) for snapshot, group in df.groupby("snapshot")]


def _pivot_scalar(metrics: pd.DataFrame, feature: str, metric: str) -> pd.DataFrame:
    rows = metrics[(metrics["feature"] == feature) & (metrics["feature_kind"] == "numeric")
                   & metrics["bin"].isna() & (metrics["metric"] == metric)]
    return rows.sort_values("safra")


def _psi_chart(semaforo: pd.DataFrame, feature: str, limits: tuple[float, float]) -> str:
    fig = go.Figure()
    rows = semaforo[(semaforo["feature"] == feature) & semaforo["psi"].notna()].sort_values("safra")
    for kind, by_kind in rows.groupby("feature_kind"):
        for snapshot, group in _series(by_kind):
            name = KIND_LABELS[kind] + (f" · foto {snapshot}" if snapshot else "")
            fig.add_trace(go.Scatter(x=group["safra"], y=group["psi"], mode="lines+markers", name=name))
    for value, color in zip(limits, (COLORS["amarelo"], COLORS["vermelho"])):
        fig.add_hline(y=value, line_dash="dash", line_color=color)
    return _fig_json(fig, "PSI contra a referência")


def _box_chart(metrics: pd.DataFrame, feature: str) -> str:
    stats = metrics[(metrics["feature"] == feature) & (metrics["feature_kind"] == "numeric") & metrics["bin"].isna()]
    wide = stats.pivot_table(index=["safra", "snapshot"], columns="metric", values="value", dropna=False)
    wide = wide.reset_index().sort_values("safra")
    fig = go.Figure()
    for snapshot, group in _series(wide):
        fig.add_trace(go.Box(
            x=group["safra"], q1=group["p25"], median=group["p50"], q3=group["p75"],
            lowerfence=group["p5"], upperfence=group["p95"], mean=group["mean"],
            name=f"foto {snapshot}" if snapshot else feature,
        ))
    fig.update_layout(boxmode="group")
    return _fig_json(fig, "Distribuição por safra (p5, p25, mediana, p75, p95)")


def _line_chart(metrics: pd.DataFrame, feature: str, metric: str, title: str) -> str:
    fig = go.Figure()
    for snapshot, group in _series(_pivot_scalar(metrics, feature, metric)):
        fig.add_trace(go.Scatter(x=group["safra"], y=group["value"], mode="lines+markers",
                                 name=f"foto {snapshot}" if snapshot else feature))
    return _fig_json(fig, title)


def _latest(df: pd.DataFrame) -> pd.DataFrame:
    """Linhas da foto mais recente (modo fotos) ou todas (modo safras)."""
    if df["snapshot"].isna().all():
        return df
    return df[df["snapshot"] == df["snapshot"].max()]


def _share_chart(metrics: pd.DataFrame, feature: str, kind: str) -> str:
    rows = _latest(metrics[(metrics["feature"] == feature) & (metrics["feature_kind"] == kind)
                           & (metrics["metric"] == "share")]).sort_values(["bin", "safra"])
    fig = go.Figure()
    for bin_, group in rows.groupby("bin"):
        fig.add_trace(go.Bar(x=group["safra"], y=group["value"], name=str(bin_)))
    fig.update_layout(barmode="stack", yaxis_tickformat=".0%")
    return _fig_json(fig, f"Distribuição por {'bin' if kind == 'binned' else 'categoria'} (foto mais recente)")


def _bin_mean_chart(metrics: pd.DataFrame, feature: str) -> str:
    rows = _latest(metrics[(metrics["feature"] == feature) & (metrics["feature_kind"] == "binned")
                           & (metrics["metric"] == "mean_raw_in_bin")]).sort_values(["bin", "safra"])
    fig = go.Figure()
    for bin_, group in rows.groupby("bin"):
        fig.add_trace(go.Scatter(x=group["safra"], y=group["value"], mode="lines+markers", name=str(bin_)))
    return _fig_json(fig, "Média da raw dentro de cada bin (de-para, foto mais recente)")


def _feature_section(metrics, semaforo, observations, feature, thresholds) -> dict:
    """Gráficos e observações de uma feature."""
    kinds = set(semaforo.loc[semaforo["feature"] == feature, "feature_kind"])
    limits = {**thresholds["default"], **thresholds.get(feature, {})}.get("psi", (0.10, 0.25))
    charts = []
    if kinds - {"id"}:
        charts.append(_psi_chart(semaforo, feature, limits))
    if "numeric" in kinds:
        charts.append(_box_chart(metrics, feature))
        charts.append(_line_chart(metrics, feature, "null_pct", "% de nulos"))
    if "binned" in kinds:
        charts.append(_share_chart(metrics, feature, "binned"))
        charts.append(_bin_mean_chart(metrics, feature))
    if "categorical" in kinds:
        charts.append(_share_chart(metrics, feature, "categorical"))
    notes = observations[observations["feature"].isna() | (observations["feature"] == feature)]
    bin_col = semaforo.loc[semaforo["feature"] == feature, "bin_col"].dropna()
    return {
        "name": feature,
        "bin_col": bin_col.iloc[0] if len(bin_col) else None,
        "charts": charts,
        "observations": notes.to_dict("records"),
    }


def _grid(semaforo: pd.DataFrame) -> dict:
    """Grade feature x safra com a cor da foto mais recente de cada safra."""
    latest = semaforo.sort_values("snapshot").groupby(["feature", "feature_kind", "safra"], dropna=False).tail(1)
    safras = sorted(latest["safra"].unique())
    rows = []
    for (feature, kind), group in latest.groupby(["feature", "feature_kind"]):
        by_safra = group.set_index("safra")
        cells = [
            {"cor": by_safra.at[s, "cor"], "title": by_safra.at[s, "triggered_by"] or by_safra.at[s, "cor"]}
            if s in by_safra.index else None
            for s in safras
        ]
        rows.append({"feature": feature, "kind": KIND_LABELS[kind], "cells": cells})
    return {"safras": safras, "rows": rows}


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
    alerts = _latest(semaforo[semaforo["cor"].isin(["amarelo", "vermelho"])])
    features = list(dict.fromkeys(semaforo.sort_values("feature")["feature"]))
    env = Environment(loader=FileSystemLoader(TEMPLATES), autoescape=select_autoescape(["html", "j2"]))
    return env.get_template("report.html.j2").render(
        run=run_info,
        plotly_js=get_plotlyjs(),
        colors=COLORS,
        kind_labels=KIND_LABELS,
        alerts=alerts.sort_values(["cor", "safra"], ascending=[False, True]).to_dict("records"),
        grid=_grid(semaforo),
        sections=[_feature_section(metrics, semaforo, observations, f, thresholds) for f in features],
        general_notes=observations[observations["feature"].isna()].to_dict("records"),
        params_json=json.dumps(run_info.get("params", {}), ensure_ascii=False, indent=2),
    )
