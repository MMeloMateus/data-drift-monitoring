"""Regra padrão de colunas sensíveis.

Uma coluna sensível nunca é lida para cálculo nem gravada em tabela, CSV ou HTML.
A regra compara **pedaços** do nome da coluna, e não o nome inteiro, para pegar as
derivações (``cpf_raiz``, ``nr_cpf``, ``cnpj_basico``...) sem falso positivo de
substring (``margem`` contém "rg", mas não tem o pedaço ``rg``).

Para incluir um termo novo, basta adicioná-lo a uma das duas listas abaixo.
"""

import re
import unicodedata
from typing import Iterable

# Pedaços de nome (separados por "_", "-", "." ou espaço) que tornam a coluna sensível.
SENSITIVE_TOKENS = {
    "cpf",
    "cnpj",
    "rg",
    "documento",
}

# Grafias "coladas", sem separador, comparadas com o nome inteiro já normalizado.
SENSITIVE_NAMES = {
    "cpfcnpj",
    "nrcpf",
    "nrcnpj",
    "nrdocumento",
    "numdocumento",
    "nudocumento",
    "nrdoc",
    "nr_doc",
    "num_doc",
    "nrrg",
}


def _normalize(column: str) -> str:
    """Retorna o nome em minúsculas e sem acentos."""
    without_accents = unicodedata.normalize("NFKD", column).encode("ascii", "ignore").decode()
    return without_accents.lower().strip()


def is_sensitive(column: str) -> bool:
    """Indica se a coluna é sensível pela regra padrão."""
    name = _normalize(column)
    tokens = set(re.split(r"[_\-.\s]+", name))
    return name in SENSITIVE_NAMES or bool(tokens & SENSITIVE_TOKENS)


def find_sensitive(columns: Iterable[str], extra: Iterable[str] = ()) -> list[str]:
    """Lista as colunas sensíveis: regra padrão + colunas informadas em ``extra``.

    Args:
        columns: colunas da tabela de entrada.
        extra: colunas declaradas sensíveis na chamada (``sensitive_cols``).

    Returns:
        As colunas de ``columns`` que são sensíveis, na ordem original.
    """
    extra_normalized = {_normalize(c) for c in extra}
    return [c for c in columns if is_sensitive(c) or _normalize(c) in extra_normalized]
