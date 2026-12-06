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

import html
import json

import pandas as pd

from drift_monitor.comparison import clean
from drift_monitor.traffic_light import COLORS, SEVERITY, worst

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
