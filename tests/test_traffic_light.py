import pandas as pd
import pytest

from drift_monitor.traffic_light import classify, validate_thresholds


def _row(**values):
    base = {"feature": "renda", "reference_value": "2024-01", "psi": None, "mean_pct": None,
            "null_pp": None, "bin_mean_pct": None, "ids_lost_pct": None}
    return {**base, **values}


def test_default_psi_levels():
    rows = pd.DataFrame([_row(psi=0.05), _row(psi=0.12), _row(psi=0.30)])
    result = classify(rows, validate_thresholds(None))
    assert list(result["cor"]) == ["verde", "amarelo", "vermelho"]
    assert pd.isna(result.loc[0, "triggered_by"])
    assert list(result["triggered_by"].iloc[1:]) == ["psi>=0.1", "psi>=0.25"]


def test_worst_color_and_all_triggered_rules():
    thresholds = validate_thresholds({"renda": {"mean_pct": (0.05, 0.10)}})
    result = classify(pd.DataFrame([_row(psi=0.12, mean_pct=-0.20)]), thresholds)
    assert result.loc[0, "cor"] == "vermelho"
    assert result.loc[0, "triggered_by"] == "psi>=0.1; mean_pct>=0.1"


def test_optional_rules_off_by_default():
    result = classify(pd.DataFrame([_row(psi=0.01, mean_pct=0.90)]), validate_thresholds(None))
    assert result.loc[0, "cor"] == "verde"


def test_without_reference():
    result = classify(pd.DataFrame([_row(reference_value=None, psi=0.9)]), validate_thresholds(None))
    assert result.loc[0, "cor"] == "sem_referencia"


@pytest.mark.parametrize("bad", [{"renda": {"xpto": (1, 2)}}, {"renda": {"psi": (0.3, 0.1)}}])
def test_invalid_thresholds(bad):
    with pytest.raises(ValueError):
        validate_thresholds(bad)


def test_classify_reusable_on_any_metric_table():
    from drift_monitor.traffic_light import worst

    table = pd.DataFrame({"indicador": ["a", "b", "c"], "atraso_pct": [0.01, 0.07, -0.2]})
    limits = validate_thresholds({"default": {"atraso_pct": (0.05, 0.10)}, "a": {"atraso_pct": (0.0, 0.005)}},
                                 rules=["atraso_pct"], defaults={"default": {}})
    result = classify(table, limits, key_col="indicador", reference_col=None)
    assert result["cor"].tolist() == ["vermelho", "amarelo", "vermelho"]
    assert worst(result["cor"]) == "vermelho"
    with pytest.raises(ValueError, match="desconhecida"):
        validate_thresholds({"default": {"psi": (0.1, 0.2)}}, rules=["atraso_pct"], defaults={"default": {}})
