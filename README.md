# Data Drift Monitoring

Ferramenta em PySpark para monitorar a estabilidade de bases de features no Databricks,
voltada a analistas de dados e times de Machine Learning.

Em ambientes com o data lake em amadurecimento, ou que consomem dados de terceiros,
dados históricos podem ser alterados sem aviso em reprocessamentos. Uma prática comum de
controle é empilhar fotos da base. Esta ferramenta analisa cada foto nova e identifica
**quais safras mudaram, em quais features e quanto**, gravando o resultado em tabelas
Delta auditáveis e num relatório HTML.

O design completo está em [`docs/design/2026-12-06-design.md`](docs/design/2026-12-06-design.md).

## Modos de uso

| Função | Quando usar |
|---|---|
| `monitor_snapshots` | **Uso principal.** Base com várias fotos empilhadas das mesmas safras: compara cada foto com a de referência, safra a safra. |
| `monitor_safras` | Base com uma única foto: analisa a evolução das features ao longo das safras. |
| `add_observation` | Registra um evento histórico (ex.: troca de fornecedor) que explica um drift. |

## O que o projeto usa

| Item | Uso |
|---|---|
| Python ≥ 3.10 | linguagem |
| PySpark ≥ 3.5 (o do Databricks Runtime) | leitura e agregação da base; nenhuma linha individual sai do Spark |
| pandas | manipulação **apenas dos agregados** (comparação, semáforo, CSV) |
| jinja2 | template do relatório HTML |
| plotly | gráficos do relatório (plotly.js embutido no HTML) |
| Delta Lake + Unity Catalog | tabelas de artefatos |
| pytest | testes locais |

No Databricks, `pandas` e `jinja2` já vêm no runtime; `plotly` costuma vir e, se não
vier, basta `%pip install plotly`. Requer Databricks Runtime 13.3 LTS ou superior
(por causa do `CLUSTER BY`; ver `drift_monitor/storage.py` para runtimes anteriores).

## Uso no Databricks

1. Clone este repositório como **Git folder** no workspace.
2. Num notebook dentro do repositório:

```python
import os, sys
sys.path.append(os.path.abspath(".."))  # raiz do repositório, se o notebook estiver em notebooks/

from drift_monitor import monitor_snapshots

result = monitor_snapshots(
    "risco.features.fs_pf_empilhada",      # nome da tabela (recomendado: registra a versão Delta)
    monitor_name="fs_pf",
    safra_col="safra",
    snapshot_col="dt_foto",
    features=["score_bureau", "qtd_consultas"],
    binned={"renda": "renda_bin"},         # de-para raw -> binada
    categorical=["uf"],
    id_col="cpf_hash",                     # só contagens: duplicados e ids que sumiram
    sensitive_cols=["nome_cliente"],       # além da regra padrão (cpf, cnpj, rg, documento)
    reference="previous",                  # "previous" (padrão) | "first" | valor
    thresholds={"default": {"psi": (0.10, 0.25)}},
    output_catalog="risco", output_schema="monitoring", table_prefix="fs_pf",
    output_dir="/Volumes/risco/monitoring/arquivos/fs_pf",
)
```

Para execução automática após cada carga, use `notebooks/job_monitor_snapshots.py` como
tarefa de um Job (parâmetros por widgets). Os notebooks `01_demo_snapshots.py` e
`02_demo_safras.py` demonstram os dois modos com dados sintéticos.

## Saídas

**Tabelas Delta** (`<output_catalog>.<output_schema>.<table_prefix>_<tabela>`):

| Tabela | Conteúdo |
|---|---|
| `_runs` | auditoria de cada execução concluída: fonte, versão Delta, parâmetros |
| `_metrics` | estatísticas descritivas por safra/foto (formato longo) |
| `_semaforo` | comparação com a referência, cor e regra que disparou |
| `_observations` | anotações de eventos históricos |

**Pasta da execução** (`<output_dir>/<monitor_name>/<data>_<run_id>/`): `report.html`
(autocontido, abre offline), `metrics.csv` e `semaforo.csv`.

## Semáforo

Limites `(amarelo, vermelho)` por regra, configuráveis por feature. Só o PSI vem ligado
por padrão (0,10 / 0,25). Regras opcionais: `mean_pct` (variação relativa da média),
`null_pp` (variação de nulos, em p.p.), `bin_mean_pct` (mudança no de-para raw/binada) e
`ids_lost_pct` (ids que sumiram entre fotos). A cor final é a pior entre as regras.

## Privacidade

* Colunas sensíveis (regra padrão em `drift_monitor/sensitive_columns.py` + `sensitive_cols`)
  nunca são lidas para cálculo; passá-las como feature gera erro.
* Valores de `id_col` nunca são gravados em tabela, CSV ou HTML.
* HTML e CSV não contêm mínimo/máximo; grupos com menos de `min_group_size` (padrão 20)
  registros são suprimidos.

## Desenvolvimento local

```powershell
python -m venv --system-site-packages .venv   # a partir de um Python com pyspark, pandas, jinja2 e pytest
.venv\Scripts\python.exe -m pip install plotly
.venv\Scripts\python.exe -m pytest
.venv\Scripts\python.exe examples\run_local_demo.py   # gera relatórios em examples/output/
```

Spark local no Windows requer Java e `winutils` (`HADOOP_HOME`).

**Tabelas simuladas em Parquet (somente testes).** Localmente não há Delta nem Unity
Catalog. Passe `local_tables_dir` junto com `output_catalog`, `output_schema` e
`table_prefix` para gravar as mesmas quatro tabelas, com o mesmo esquema, como Parquet em
`<local_tables_dir>/<catalog>.<schema>.<prefix>_<tabela>/`:

```python
from drift_monitor.storage import read_table, table_names

monitor_snapshots(..., output_catalog="demo", output_schema="monitoring", table_prefix="drift",
                  local_tables_dir="examples/output/tables")

names = table_names("demo", "monitoring", "drift")
read_table(spark, "semaforo", names, "examples/output/tables").show()
```

Em produção, omita `local_tables_dir`: as tabelas são Delta no Unity Catalog.
