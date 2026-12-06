"""Relatório HTML autocontido (um único arquivo, abre offline).

O HTML é montado em Python puro, sem bibliotecas de template. Os gráficos usam
``plotly``, que é **opcional**: sem ele, o relatório é gerado mesmo assim, com o resumo,
os alertas e a grade do semáforo, e um aviso no lugar dos gráficos.

Privacidade: tudo o que entra aqui fica visível no "inspecionar elemento". Por isso a
função recebe **apenas agregados** já filtrados (``storage.shareable_metrics``): sem
linhas individuais, sem ids, sem mínimo/máximo, com grupos pequenos suprimidos. Todo
texto vindo de dados ou de usuários passa por ``html.escape``.
"""

import html
import json

import pandas as pd

from drift_monitor.comparison import clean

try:
    import plotly.graph_objects as go
    from plotly.offline import get_plotlyjs

    PLOTLY_AVAILABLE = True
except ImportError:  # ambiente sem plotly: o relatório sai sem gráficos
    PLOTLY_AVAILABLE = False

COLORS = {"verde": "#2e7d32", "amarelo": "#f9a825", "vermelho": "#c62828", "sem_referencia": "#9e9e9e"}
KIND_LABELS = {"numeric": "raw", "binned": "binada", "categorical": "categórica", "id": "ids"}

STYLE = """
  body { font-family: "Segoe UI", Arial, sans-serif; margin: 0; color: #212121; background: #fafafa; }
  header { background: #1f3a5f; color: #fff; padding: 24px 40px; }
  header h1 { margin: 0 0 4px; font-size: 24px; }
  header p { margin: 0; opacity: .85; }
  main { padding: 24px 40px; max-width: 1400px; }
  section { background: #fff; border: 1px solid #e0e0e0; border-radius: 8px; padding: 20px 24px; margin-bottom: 24px; }
  h2 { font-size: 18px; margin-top: 0; }
  table { border-collapse: collapse; font-size: 13px; }
  th, td { border: 1px solid #e0e0e0; padding: 6px 10px; text-align: left; }
  th { background: #f5f5f5; }
  .meta td:first-child { font-weight: 600; background: #f5f5f5; }
  .dot { display: inline-block; width: 12px; height: 12px; border-radius: 50%; vertical-align: middle; }
  .grid td.cell { width: 26px; height: 22px; padding: 0; }
  .grid th.rot { writing-mode: vertical-rl; transform: rotate(180deg); font-weight: 400; }
  .charts { display: grid; grid-template-columns: repeat(auto-fit, minmax(560px, 1fr)); gap: 12px; }
  .note { background: #fff8e1; border-left: 4px solid #f9a825; padding: 8px 12px; margin: 6px 0; font-size: 13px; }
  .legend span { margin-right: 16px; font-size: 13px; }
  .ok { color: #2e7d32; }
  .muted { color: #757575; font-size: 12px; }
  details pre { background: #f5f5f5; padding: 12px; font-size: 12px; overflow-x: auto; }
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
    fig.update_layout(title=title, template="plotly_white", height=360, margin={"t": 50, "l": 50, "r": 20, "b": 40})
    return fig.to_json().replace("</", "<\\/")  # o JSON vai dentro de <script>: nunca fechar a tag


def _series(df: pd.DataFrame) -> list:
    """Uma série por foto (modo fotos) ou uma série única (modo safras)."""
    if df["snapshot"].isna().all():
        return [(None, df)]
    return [(snapshot, group) for snapshot, group in df.groupby("snapshot")]


def _latest(df: pd.DataFrame) -> pd.DataFrame:
    """Linhas da foto mais recente (modo fotos) ou todas (modo safras)."""
    if df["snapshot"].isna().all():
        return df
    return df[df["snapshot"] == df["snapshot"].max()]


def _psi_chart(semaforo: pd.DataFrame, feature: str, limits: tuple) -> str:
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


def _null_chart(metrics: pd.DataFrame, feature: str) -> str:
    rows = metrics[(metrics["feature"] == feature) & (metrics["feature_kind"] == "numeric")
                   & metrics["bin"].isna() & (metrics["metric"] == "null_pct")].sort_values("safra")
    fig = go.Figure()
    for snapshot, group in _series(rows):
        fig.add_trace(go.Scatter(x=group["safra"], y=group["value"], mode="lines+markers",
                                 name=f"foto {snapshot}" if snapshot else feature))
    fig.update_layout(yaxis_tickformat=".1%")
    return _fig_json(fig, "% de nulos")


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

def _dot(color: str) -> str:
    return f'<span class="dot" style="background: {COLORS[color]}"></span> {_e(color)}'


def _run_section(run: dict, params_json: str) -> str:
    version = run.get("source_delta_version")
    version = version if version is not None else "não disponível (entrada em DataFrame ou fonte não Delta)"
    rows = [
        ("Fonte", run["source"]),
        ("Versão Delta da fonte", version),
        ("Linhas lidas", f"{run['rows_in']:,}".replace(",", ".")),
        ("Run id", run["run_id"]),
        ("Versão do código", run["code_version"]),
    ]
    table = "".join(f"<tr><td>{_e(k)}</td><td>{_e(v)}</td></tr>" for k, v in rows)
    return (f'<section><h2>Execução</h2><table class="meta">{table}</table>'
            f"<details><summary>Parâmetros da chamada</summary><pre>{_e(params_json)}</pre></details></section>")


def _alerts_section(alerts: pd.DataFrame, snapshots_mode: bool) -> str:
    title = "O que mudou na foto mais recente" if snapshots_mode else "Alertas"
    if alerts.empty:
        return f'<section><h2>{title}</h2><p class="ok">Nenhuma feature em amarelo ou vermelho.</p></section>'
    photo_th = "<th>Foto</th>" if snapshots_mode else ""
    rows = []
    for a in alerts.to_dict("records"):
        photo_td = f"<td>{_e(a['snapshot'])}</td>" if snapshots_mode else ""
        pair = f" / {_e(a['bin_col'])}" if a.get("bin_col") else ""
        rows.append(
            f"<tr><td>{_dot(a['cor'])}</td><td>{_e(a['safra'])}</td>{photo_td}"
            f"<td>{_e(a['feature'])}{pair}</td><td>{_e(KIND_LABELS[a['feature_kind']])}</td>"
            f"<td>{_e(a['reference_value'])}</td><td>{_e(a['triggered_by'])}</td></tr>"
        )
    header = (f"<tr><th></th><th>Safra</th>{photo_th}<th>Feature</th><th>Análise</th>"
              "<th>Referência</th><th>Regras disparadas</th></tr>")
    return f"<section><h2>{title}</h2><table>{header}{''.join(rows)}</table></section>"


def _grid_section(semaforo: pd.DataFrame) -> str:
    """Grade feature x safra com a cor da foto mais recente de cada safra."""
    latest = semaforo.sort_values("snapshot").groupby(["feature", "feature_kind", "safra"], dropna=False).tail(1)
    safras = sorted(latest["safra"].unique())
    legend = "".join(f"<span>{_dot(name)}</span>" for name in COLORS)
    header = "<tr><th>Feature</th><th>Análise</th>" + "".join(f'<th class="rot">{_e(s)}</th>' for s in safras) + "</tr>"
    rows = []
    for (feature, kind), group in latest.groupby(["feature", "feature_kind"]):
        by_safra = group.set_index("safra")
        cells = []
        for s in safras:
            if s not in by_safra.index:
                cells.append('<td class="cell"></td>')
                continue
            cor, rule = by_safra.at[s, "cor"], by_safra.at[s, "triggered_by"]
            cells.append(f'<td class="cell" style="background: {COLORS[cor]}" title="{_e(rule) or _e(cor)}"></td>')
        rows.append(f"<tr><td>{_e(feature)}</td><td>{_e(KIND_LABELS[kind])}</td>{''.join(cells)}</tr>")
    return (f'<section><h2>Semáforo por feature e safra</h2><p class="legend">{legend}</p>'
            f'<table class="grid">{header}{"".join(rows)}</table></section>')


def _notes(observations: pd.DataFrame) -> str:
    items = []
    for n in observations.to_dict("records"):
        where = _e(n.get("safra")) or "todas as safras"
        if n.get("snapshot"):
            where += f" · foto {_e(n['snapshot'])}"
        items.append(f'<div class="note"><b>{where}</b> · {_e(n["text"])} <i>({_e(n["author"])})</i></div>')
    return "".join(items)


def _feature_sections(metrics, semaforo, observations, thresholds) -> str:
    """Uma seção por feature: observações e gráficos (ou aviso, sem plotly)."""
    sections, chart_id = [], 0
    for feature in sorted(set(semaforo["feature"])):
        kinds = set(semaforo.loc[semaforo["feature"] == feature, "feature_kind"])
        if kinds == {"id"}:
            continue
        bin_col = semaforo.loc[semaforo["feature"] == feature, "bin_col"].dropna()
        title = _e(feature) + (f" <small>(binada: {_e(bin_col.iloc[0])})</small>" if len(bin_col) else "")
        notes = _notes(observations[observations["feature"] == feature])
        if PLOTLY_AVAILABLE:
            blocks = []
            for chart in _feature_charts(metrics, semaforo, feature, thresholds):
                chart_id += 1
                blocks.append(
                    f'<div id="chart-{chart_id}"></div><script>(function(){{var f={chart};'
                    f'Plotly.newPlot("chart-{chart_id}",f.data,f.layout,{{displaylogo:false,responsive:true}});}})();</script>'
                )
            body = f'<div class="charts">{"".join(blocks)}</div>'
        else:
            body = '<p class="muted">Gráficos indisponíveis: a biblioteca plotly não está instalada.</p>'
        sections.append(f"<section><h2>{title}</h2>{notes}{body}</section>")
    return "".join(sections)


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
    alerts = _latest(semaforo[semaforo["cor"].isin(["amarelo", "vermelho"])])
    alerts = alerts.sort_values(["cor", "safra"], ascending=[False, True])
    general = observations[observations["feature"].isna()]
    general_section = f"<section><h2>Observações gerais</h2>{_notes(general)}</section>" if len(general) else ""
    plotly_js = f"<script>{get_plotlyjs()}</script>" if PLOTLY_AVAILABLE else ""
    mode = "fotos empilhadas" if snapshots_mode else "safras"
    params_json = json.dumps(run_info.get("params", {}), ensure_ascii=False, indent=2)

    return f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<title>Data Drift Monitoring · {_e(run_info["monitor_name"])}</title>
{plotly_js}
<style>{STYLE}</style>
</head>
<body>
<header>
  <h1>Data Drift Monitoring · {_e(run_info["monitor_name"])}</h1>
  <p>Modo {mode} · referência: {_e(run_info["reference"])} · execução {_e(run_info["run_ts"])}</p>
</header>
<main>
{_run_section(run_info, params_json)}
{_alerts_section(alerts, snapshots_mode)}
{_grid_section(semaforo)}
{general_section}
{_feature_sections(metrics, semaforo, observations, thresholds)}
<p class="muted">Relatório gerado a partir de agregados. Não contém valores individuais, ids, mínimos ou
máximos; grupos com menos de {_e(run_info["min_group_size"])} registros aparecem suprimidos.</p>
</main>
</body>
</html>
"""
