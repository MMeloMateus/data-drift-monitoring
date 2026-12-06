# Data Drift Monitoring — Plano de Implementação

**Objetivo:** implementar o pacote `drift_monitor` descrito no design.

**Arquitetura:** o Spark lê a base e produz apenas agregados (`profiling.py`). A
comparação com a referência e o semáforo operam sobre esses agregados em pandas, pois são
poucas linhas. A gravação vai para tabelas Delta e para uma pasta, e o HTML é gerado a
partir dos agregados.

**Spec:** `docs/design/2026-12-06-design.md`

## Tudo o que o projeto usa

| Item | Onde | Para quê |
|---|---|---|
| Python ≥ 3.10 | Databricks (DBR 13.3 LTS+) e local | linguagem |
| PySpark | Databricks: o do runtime (3.5+); local: 4.2 (env conda `spark_optbin`) | leitura e agregação da base |
| pandas | já vem no DBR e no env local | manipular **apenas agregados** (comparação, semáforo, CSV) |
| jinja2 | já vem no DBR e no env local | template do HTML |
| plotly | DBR: já incluso (senão `%pip install plotly`); local: instalado num `.venv` do projeto | gráficos do HTML (plotly.js embutido) |
| pytest | local | testes |
| Delta Lake + Unity Catalog | Databricks | tabelas de artefatos (`CREATE TABLE`, `DESCRIBE HISTORY`) |
| Java 21 + `C:\hadoop` (winutils) | local, já instalados | Spark local no Windows |

Nenhuma outra dependência. Localmente, a escrita em Delta **não** é testada: o env local
não tem `delta-spark`. Ela é validada na primeira execução no Databricks.

## Global Constraints

- PEP 8, docstrings em português, funções curtas.
- Nenhum valor de `id_col` ou de coluna sensível em tabela, CSV ou HTML.
- HTML sem `min`/`max`; grupos com `n < min_group_size` (padrão 20) suprimidos.
- Nomes de catálogo, esquema e prefixo: regex `^[a-z0-9_]+$`; os três juntos ou nenhum.
- Referência padrão `"previous"`; PSI com ε = 1e-4; limites padrão de PSI (0,10; 0,25).
- Máximo de 30 categorias por coluna categórica declarada.
- Código compatível com PySpark 3.5 (sem APIs exclusivas da 4.x).

## Review Focus

1. Safra/foto sem a foto de referência (`reference` = valor) → `sem_referencia`, sem erro.
2. Feature 100% nula ou constante → as bordas de decil colapsam; o PSI não pode quebrar.
3. Bin que existe na referência e some no período (ou o contrário) → ε, sem divisão por zero.
4. Média da referência igual a 0 → `mean_pct` nulo, e a regra é ignorada.
5. Coluna sensível com nome derivado (`nr_cpf_raiz`) passada como feature → erro antes de calcular.

## Tarefas

### Task 1: Esqueleto, colunas sensíveis e validação
**Files:** `pyproject.toml`, `drift_monitor/__init__.py`, `drift_monitor/sensitive_columns.py`, `tests/conftest.py`, `tests/test_sensitive_columns.py`
- `is_sensitive(column: str) -> bool`; `find_sensitive(columns, extra=()) -> list[str]`.
- Testes: pega `cpf`, `cpf_raiz`, `nr_cpf`, `cpf_hash`, `cnpj_basico`, `cpf_cnpj`, `nr_rg`,
  `nr_documento`, `nrdocumento`, `NR-CPF`; não pega `margem`, `carga`, `orgao`, `renda`.
- `conftest.py`: fixture `spark` (local[2], session scope).

### Task 2: Dados sintéticos e profiling
**Files:** `drift_monitor/synthetic.py`, `drift_monitor/profiling.py`, `tests/test_profiling.py`
- `make_credit_data(spark, n_safras=12, n_snapshots=3, n_per_safra=2000, seed=42) -> DataFrame`
  com colunas `dt_foto, safra, cpf_hash, nome_cliente, renda, renda_bin, score_bureau,
  qtd_consultas, idade, uf` e o drift injetado da §7 do design.
- `decile_edges(df, feature, axis_col) -> list[float]`: decis do ponto mais antigo, sem duplicatas.
- `profile(df, features, binned, categorical, id_col, edges) -> pandas.DataFrame` longo, com
  colunas `safra, snapshot, feature, bin_col, feature_kind, bin, metric, value, n_group`.
  O Spark faz duas agregações (estatísticas e distribuições), via empilhamento das features.
- Testes com DataFrame pequeno, montado à mão: `n`, `null_pct`, `mean`, a soma dos `share` = 1,
  `mean_raw_in_bin`, `dup_ids`, e feature constante sem erro.

### Task 3: Comparação, PSI e semáforo
**Files:** `drift_monitor/comparison.py`, `drift_monitor/traffic_light.py`, `tests/test_comparison.py`, `tests/test_traffic_light.py`
- `reference_map(points: pd.DataFrame, axis: str, partition: str|None, reference: str) -> pd.DataFrame`.
- `psi(expected: pd.Series, actual: pd.Series) -> float` (alinhado pela união dos bins, ε).
- `compare(metrics, ref_map) -> pd.DataFrame` com `psi, mean_pct, null_pp, bin_mean_pct`.
- `id_churn(df, id_col, ref_map) -> pd.DataFrame` (Spark; só contagens saem).
- `classify(comparison, thresholds) -> pd.DataFrame` adiciona `cor, triggered_by`.
- Testes: previous/first/valor; PSI de distribuições iguais = 0 e PSI de um caso calculado
  à mão; bin ausente; pior cor; `triggered_by` com duas regras; média de referência 0.

### Task 4: Gravação e relatório
**Files:** `drift_monitor/storage.py`, `drift_monitor/report.py`, `drift_monitor/templates/report.html.j2`, `tests/test_storage.py`, `tests/test_report.py`
- `table_names(catalog, schema, prefix) -> dict[str, str] | None`; DDL conforme a §6.1.
- `ensure_tables`, `append_table`, `write_run_folder`, `source_delta_version`, `suppress`.
- `render_report(...) -> str` (HTML autocontido).
- Testes: validação dos identificadores; a supressão zera o valor; o HTML não contém ids,
  `min`/`max` nem nome de coluna sensível.

### Task 5: API pública, notebooks e README
**Files:** `drift_monitor/api.py`, `notebooks/*.py`, `README.md`, `CHANGELOG.md`, `tests/test_api.py`
- `monitor_safras(...)`, `monitor_snapshots(...)`, `add_observation(...)`, `MonitorResult`.
- Testes ponta a ponta com os dados sintéticos: o semáforo acende exatamente onde houve
  injeção de drift; erros de validação (coluna inexistente, coluna sensível como feature,
  referência inexistente, mais de 30 categorias, parâmetros de tabela parciais).

### Task 6: Demo e revisão
- Gerar o HTML de exemplo em `examples/`, abri-lo no navegador e revisar a branch.
