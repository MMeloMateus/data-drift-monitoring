"""Semáforo: transforma as comparações em verde, amarelo ou vermelho.

Limites são pares ``(amarelo, vermelho)``. O padrão liga só o PSI; as outras regras
valem apenas para quem as configurar::

    thresholds = {
        "default": {"psi": (0.10, 0.25)},
        "renda":   {"psi": (0.05, 0.15), "mean_pct": (0.05, 0.10)},
    }

A cor final é a pior entre as regras, e todas as regras que dispararam são registradas
em ``triggered_by``.
"""

import pandas as pd

RULES = ("psi", "mean_pct", "null_pp", "bin_mean_pct", "ids_lost_pct")
DEFAULT_THRESHOLDS = {"default": {"psi": (0.10, 0.25)}}
COLOR_ORDER = ["verde", "amarelo", "vermelho"]


def validate_thresholds(thresholds: dict | None) -> dict:
    """Combina os limites informados com o padrão e valida nomes e valores.

    Raises:
        ValueError: regra desconhecida ou limite amarelo maior que o vermelho.
    """
    merged = {"default": dict(DEFAULT_THRESHOLDS["default"])}
    for feature, rules in (thresholds or {}).items():
        merged.setdefault(feature, {}).update(rules)
    for feature, rules in merged.items():
        for rule, limits in rules.items():
            if rule not in RULES:
                raise ValueError(f"Regra desconhecida '{rule}' em thresholds['{feature}']. Use: {RULES}.")
            yellow, red = limits
            if yellow > red:
                raise ValueError(f"thresholds['{feature}']['{rule}']: amarelo ({yellow}) > vermelho ({red}).")
    return merged


def _classify_row(row: pd.Series, thresholds: dict) -> tuple[str, str | None]:
    """Cor e regras disparadas de uma linha de comparação."""
    if row["reference_value"] is None or pd.isna(row["reference_value"]):
        return "sem_referencia", None
    rules = {**thresholds["default"], **thresholds.get(row["feature"], {})}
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


def classify(comparison: pd.DataFrame, thresholds: dict) -> pd.DataFrame:
    """Adiciona as colunas ``cor`` e ``triggered_by`` às comparações.

    Args:
        comparison: saída de ``comparison.compare`` (com o churn de ids, se houver).
        thresholds: limites já validados por ``validate_thresholds``.
    """
    result = comparison.copy()
    classified = [_classify_row(row, thresholds) for _, row in result.iterrows()]
    result["cor"] = [c for c, _ in classified]
    result["triggered_by"] = [t for _, t in classified]
    return result
