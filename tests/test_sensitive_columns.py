import pytest

from drift_monitor.sensitive_columns import find_sensitive, is_sensitive


@pytest.mark.parametrize(
    "column",
    ["cpf", "cpf_raiz", "nr_cpf", "cpf_hash", "cnpj_raiz", "cnpj_basico", "cpf_cnpj",
     "nr_rg", "nr_documento", "num_documento", "nrdocumento", "NR-CPF", "nr_cpf_raiz", "cpfcnpj"],
)
def test_detects_sensitive_derivations(column):
    assert is_sensitive(column)


@pytest.mark.parametrize("column", ["margem", "carga", "orgao", "renda", "score_bureau", "safra"])
def test_ignores_non_sensitive(column):
    assert not is_sensitive(column)


def test_find_sensitive_adds_extra_columns():
    columns = ["safra", "cpf_raiz", "nome_cliente", "renda"]
    assert find_sensitive(columns, extra=["NOME_CLIENTE"]) == ["cpf_raiz", "nome_cliente"]
