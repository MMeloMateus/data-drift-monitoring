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

import pandas as pd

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
