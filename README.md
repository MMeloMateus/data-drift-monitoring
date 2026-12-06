# Data Drift Monitoring

Ferramenta em PySpark para monitorar a estabilidade de bases de features no Databricks,
voltada a analistas de dados e times de Machine Learning.

## O problema

Em ambientes com o data lake ainda em amadurecimento, ou que consomem dados de terceiros,
dados históricos podem ser alterados sem aviso prévio. Num reprocessamento, um fornecedor
pode reenviar a base completa, alterar a forma de carga ou corrigir uma regra de negócio.
Nesses casos, safras já consolidadas passam a ter valores diferentes. Quando a alteração é
identificada tarde, os relatórios deixam de refletir os dados vigentes, as análises perdem
a reprodutibilidade e os modelos treinados sobre a versão anterior perdem a referência.

Uma prática comum de controle é **empilhar fotos**: a cada carga ou reprocessamento,
salva-se uma nova foto da base, identificada pela data, junto às anteriores. Empilhar,
porém, apenas preserva o histórico. Ainda é necessário analisar cada nova foto e
identificar o que mudou.

## Público-alvo

Analistas de dados em geral, com foco principal em cientistas de dados e times de Machine
Learning, que dependem da estabilidade das bases de features para treinar, validar e
monitorar modelos.

## O que este projeto faz

O Data Drift Monitoring automatiza essa análise. Ele roda em PySpark no Databricks e foi
projetado para ser executado por um Job logo após cada atualização da base empilhada:

- **Uso principal, `monitor_snapshots`:** compara cada foto nova com as anteriores, safra a
  safra, e aponta quais safras antigas mudaram, em quais features e quanto;
- **Uso secundário, `monitor_safras`:** com uma única foto, faz a análise exploratória da
  evolução das features ao longo das safras;
- grava tudo em tabelas Delta auditáveis, que servem de fonte para uma sala do Databricks
  Genie (caso de uso de IA: "o que mudou na base X e quando?");
- gera um relatório HTML para stakeholders, sem ficar preso a ele;
- tem código simples o suficiente para ser mantido por profissionais em início de carreira.

**Critério de sucesso:** alterações em dados históricos são identificadas na mesma data em
que a nova foto é carregada, antes de afetarem modelos, análises ou relatórios.

O design completo está em [`docs/design/2026-12-06-design.md`](docs/design/2026-12-06-design.md).

## Modos de uso

| Função | Quando usar |
|---|---|
| `monitor_snapshots` | **Uso principal.** Base com várias fotos empilhadas das mesmas safras: compara cada foto com a de referência, safra a safra. |
| `monitor_safras` | Base com uma única foto: analisa a evolução das features ao longo das safras. |
| `add_observation` | Registra um evento histórico (ex.: troca de fornecedor) que explica um drift. |

## Arquitetura do código

`api.py` é a interface pública do pacote (as funções acima) e coordena as etapas; cada
um dos demais módulos executa uma única etapa:

```
monitor_snapshots / monitor_safras  ──►  _run  [api.py]
   1. validações ............ api.py, sensitive_columns.py, traffic_light.py
   2. estatísticas .......... profiling.py      (única leitura completa da base, no Spark)
   3. comparação ............ comparison.py     (referência, PSI, variações, perda de ids)
   4. semáforo .............. traffic_light.py  (verde / amarelo / vermelho)
   5. gravação .............. storage.py        (tabelas Delta ou Parquet, CSVs)
   6. relatório ............. report.py         (HTML, Python puro)
```

Somente agregados (contagens, médias, quantis, proporções) saem do Spark; nenhum id ou
coluna sensível chega às tabelas ou ao HTML. A árvore completa de chamadas, a
responsabilidade de cada módulo e onde alterar cada coisa estão em
[`docs/arquitetura_do_codigo.md`](docs/arquitetura_do_codigo.md).

## O que o projeto usa

| Item | Uso |
|---|---|
| Python ≥ 3.10 | linguagem |
| PySpark ≥ 3.5 (o do Databricks Runtime) | leitura e agregação da base; nenhuma linha individual sai do Spark |
| pandas | manipulação **apenas dos agregados** (comparação, semáforo, CSV) |
| plotly (opcional) | gráficos do relatório (plotly.js embutido no HTML) |
| Delta Lake + Unity Catalog | tabelas de artefatos |
| pytest | testes locais |

As únicas dependências obrigatórias são `pyspark` e `pandas`, presentes em qualquer
Databricks Runtime. O HTML é montado em Python puro. O `plotly` é opcional: sem ele, o
`report.html` é gerado normalmente (resumo, alertas e grade do semáforo), apenas sem os
gráficos; para tê-los, basta `%pip install plotly`. Requer Databricks Runtime 13.3 LTS ou superior
(por causa do `CLUSTER BY`; ver `drift_monitor/storage.py` para runtimes anteriores).

## Uso no Databricks

O passo a passo completo (permissões, Job disparado por atualização da tabela, consultas
SQL e sala do Genie) está no [guia de uso no Databricks](docs/guia_databricks.md), que
cobre as duas formas de instalação:

| Forma | Quando usar | Como |
|---|---|---|
| **Com Git folder** | o workspace permite Git folders | clonar o repositório (seção abaixo) |
| **Sem Git folder** | sem acesso a Git folders ou sem permissão para instalar pacotes | colar [`dist/drift_monitor_standalone.py`](dist/drift_monitor_standalone.py) numa célula, ou importá-lo como notebook e usar `%run`; ver o [guia de copiar e colar](docs/guia_copiar_e_colar.md) |

### Com Git folder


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

**Tabelas Delta** (`<output_catalog>.<output_schema>.<table_prefix>_<tabela>`; para gravar
alguma tabela em outro catálogo ou esquema, use `output_tables`, ex.:
`output_tables={"observations": "risco.governanca.drift_observacoes"}`):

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
python -m venv --system-site-packages .venv   # a partir de um Python com pyspark, pandas e pytest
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

**Arquivo copiar-e-colar.** Depois de alterar o pacote, gere o arquivo único de novo e
versione-o junto com a mudança (o teste `tests/test_standalone.py` falha se estiver
desatualizado):

```powershell
.venv\Scripts\python.exe scripts\build_standalone.py
```
