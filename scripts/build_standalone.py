"""Gera ``dist/drift_monitor_standalone.py``: o pacote inteiro num único arquivo.

Serve para quem não tem acesso a Git folders no Databricks: basta copiar o conteúdo do
arquivo gerado, colar numa célula de notebook e executar (ou importar o arquivo como
notebook e usar ``%run``).

O código-fonte continua sendo o pacote ``drift_monitor/``. Este script apenas junta os
módulos, na ordem de dependência, e faz três ajustes mecânicos:

* remove os imports internos (``from drift_monitor...``) e agrupa os externos no topo;
* troca ``storage.<função>`` por ``<função>`` em ``api.py``;
* embute o template HTML como texto (num notebook não existe ``__file__``).

Uso, a partir da raiz do repositório::

    .venv/Scripts/python.exe scripts/build_standalone.py

Sempre que o pacote mudar, rode o script de novo e versione o arquivo gerado. O teste
``tests/test_standalone.py`` falha se o arquivo estiver desatualizado.
"""

import ast
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PACKAGE = os.path.join(ROOT, "drift_monitor")
OUTPUT = os.path.join(ROOT, "dist", "drift_monitor_standalone.py")

# Ordem de dependência: cada módulo só usa nomes dos anteriores.
MODULES = ["sensitive_columns", "profiling", "comparison", "traffic_light", "synthetic", "storage", "report", "api"]

# Substituições exatas por módulo: (texto original, texto novo). Cada uma deve ocorrer uma vez.
REPLACEMENTS = {
    "report": [
        ('TEMPLATES = os.path.join(os.path.dirname(__file__), "templates")\n', ""),
        ("loader=FileSystemLoader(TEMPLATES)", 'loader=DictLoader({"report.html.j2": REPORT_TEMPLATE})'),
        ("from jinja2 import Environment, FileSystemLoader, select_autoescape",
         "from jinja2 import DictLoader, Environment, select_autoescape"),
    ],
}

TRIPLE_QUOTES = '"' * 3

HEADER = """# Databricks notebook source
# MAGIC %md
# MAGIC # drift_monitor (versão copiar e colar) · v{version}
# MAGIC
# MAGIC Arquivo **gerado automaticamente** por `scripts/build_standalone.py`. Não edite à mão:
# MAGIC altere o pacote `drift_monitor/` e gere de novo.
# MAGIC
# MAGIC **Como usar sem Git folder**
# MAGIC 1. Se o cluster não tiver `plotly`, execute antes `%pip install plotly` numa célula.
# MAGIC 2. Copie todo este arquivo, cole numa célula de um notebook e execute.
# MAGIC    (Alternativa: importe o arquivo como notebook e use `%run ./drift_monitor_standalone`.)
# MAGIC 3. As funções `monitor_snapshots`, `monitor_safras` e `add_observation` ficam
# MAGIC    disponíveis no notebook. Exemplos no README do repositório.

# COMMAND ----------

__version__ = "{version}"
"""


def _read(path: str) -> str:
    with open(path, encoding="utf-8") as file:
        return file.read()


def _apply(name: str, source: str) -> str:
    """Aplica os ajustes mecânicos de um módulo, falhando se algum trecho não for encontrado."""
    for old, new in REPLACEMENTS.get(name, []):
        if source.count(old) != 1:
            raise RuntimeError(f"{name}.py: trecho esperado não encontrado exatamente uma vez: {old!r}")
        source = source.replace(old, new)
    if name == "api":
        source = re.sub(r"\bstorage\.(\w+)", r"\1", source)
    return source


def _split_imports(source: str) -> tuple[list[str], str]:
    """Separa os imports externos (vão para o topo) do resto do código."""
    imports, body = [], []
    for line in source.splitlines():
        if line.startswith("from drift_monitor"):
            continue
        if line.startswith(("import ", "from ")):
            imports.append(line)
        else:
            body.append(line)
    return imports, "\n".join(body).strip() + "\n"


def _merge_imports(lines: list[str]) -> str:
    """Junta imports repetidos: ``from x import a`` + ``from x import a, b`` vira uma linha."""
    plain, from_imports = set(), {}
    for line in lines:
        if line.startswith("import "):
            plain.add(line)
            continue
        module, names = re.match(r"from (\S+) import (.+)", line).groups()
        from_imports.setdefault(module, set()).update(n.strip() for n in names.split(","))
    merged = sorted(plain) + [f"from {m} import {', '.join(sorted(n))}" for m, n in sorted(from_imports.items())]
    return "\n".join(merged)


def _check_unique_names(sources: dict[str, str]) -> None:
    """Garante que nenhum nome de topo se repete entre módulos (todos dividem o mesmo escopo)."""
    seen = {}
    for name, source in sources.items():
        for node in ast.parse(source).body:
            if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
                targets = [node.name]
            else:
                targets = [t.id for t in getattr(node, "targets", []) if isinstance(t, ast.Name)]
            for target in targets:
                if target in seen:
                    raise RuntimeError(f"Nome '{target}' definido em {seen[target]}.py e {name}.py.")
                seen[target] = name


def build() -> str:
    """Monta o conteúdo do arquivo único."""
    version = re.search(r'__version__ = "([^"]+)"', _read(os.path.join(PACKAGE, "__init__.py")))[1]
    template = _read(os.path.join(PACKAGE, "templates", "report.html.j2"))
    if TRIPLE_QUOTES in template or template.endswith("\\"):
        raise RuntimeError("O template não pode conter aspas triplas nem terminar em barra invertida.")

    sources = {name: _apply(name, _read(os.path.join(PACKAGE, f"{name}.py"))) for name in MODULES}
    _check_unique_names(sources)

    all_imports, bodies = [], []
    for name, source in sources.items():
        imports, body = _split_imports(source)
        all_imports += imports
        bodies.append(f"# {'=' * 76}\n# drift_monitor/{name}.py\n# {'=' * 76}\n\n{body}")

    parts = [
        HEADER.format(version=version),
        _merge_imports(all_imports),
        f"\nREPORT_TEMPLATE = r{TRIPLE_QUOTES}{template}{TRIPLE_QUOTES}\n",
        *bodies,
    ]
    return "\n".join(parts)


def main() -> None:
    """Grava o arquivo único em ``dist/``."""
    os.makedirs(os.path.dirname(OUTPUT), exist_ok=True)
    with open(OUTPUT, "w", encoding="utf-8", newline="\n") as file:
        file.write(build())
    print(f"Gerado: {os.path.relpath(OUTPUT, ROOT)}")


if __name__ == "__main__":
    main()
