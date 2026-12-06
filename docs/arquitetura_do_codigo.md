# Arquitetura do código

Este documento descreve como o pacote `drift_monitor` está organizado e em que ordem
as funções são chamadas. O objetivo é que qualquer pessoa consiga localizar onde cada
etapa acontece antes de alterar o código.

## Visão geral

O pacote expõe três funções públicas, todas em `api.py`:

| Função | Uso |
|---|---|
| `monitor_snapshots` | compara fotos empilhadas da mesma safra (uso principal) |
| `monitor_safras` | analisa a evolução das features ao longo das safras (uma foto) |
| `add_observation` | registra um evento histórico na tabela de observações |

O termo **API** aqui não se refere a um serviço web. Ele designa a interface pública do
pacote, ou seja, o conjunto de funções que o usuário chama. Os demais módulos são
internos: cada um executa uma única etapa, e `api.py` coordena a ordem entre eles.

```mermaid
flowchart LR
    U[Notebook / Job] --> API[api.py<br/>interface pública e orquestração]
    API --> SC[sensitive_columns.py<br/>colunas proibidas]
    API --> PR[profiling.py<br/>estatísticas no Spark]
    API --> CO[comparison.py<br/>referência, PSI, variações]
    API --> TL[traffic_light.py<br/>semáforo]
    API --> ST[storage.py<br/>tabelas e pasta]
    API --> RE[report.py<br/>HTML]
    SY[synthetic.py<br/>dados de teste] -.-> T[testes e demos]
```

## Fluxo de uma execução

`monitor_snapshots` e `monitor_safras` executam o mesmo fluxo, implementado na função
interna `_run`. A única diferença é o eixo comparado: a foto (dentro de cada safra) ou a
safra.

```
monitor_snapshots(...)  ─┐
monitor_safras(...)     ─┴─► _run(...)                                     [api.py]
   │
   ├─  1. validate_thresholds ............ traffic_light.py   valida os limites do semáforo
   ├─  2. table_names .................... storage.py         monta <catálogo>.<esquema>.<prefixo>_<tabela>
   ├─  3. _validate_columns .............. api.py             colunas existem? alguma é sensível?
   │        └─ find_sensitive ............ sensitive_columns.py
   ├─  4. seleção das colunas ............ api.py             colunas sensíveis ficam de fora aqui
   ├─  5. _validate_data ................. api.py             máx. 30 categorias; referência existe
   ├─  6. decile_edges ................... profiling.py       grade de decis para o PSI das raws
   ├─  7. profile ........................ profiling.py       única leitura completa da base (Spark)
   │        ├─ _distributions                                 % por decil, bin e categoria
   │        ├─ _numeric_stats                                 n, nulos, média, quantis...
   │        ├─ _edge_rows                                     bordas dos decis
   │        └─ _duplicated_ids                                contagem de ids duplicados
   ├─  8. reference_map .................. comparison.py      liga cada período à sua referência
   ├─  9. compare ........................ comparison.py      PSI, mean_pct, null_pp, bin_mean_pct
   ├─ 10. id_churn ....................... comparison.py      com id_col: ids que sumiram/surgiram
   ├─ 11. classify ....................... traffic_light.py   verde / amarelo / vermelho
   ├─ 12. suppress ....................... storage.py         anula grupos com n < min_group_size
   ├─ 13. _run_info ...................... api.py             linha de auditoria da execução
   │        └─ source_delta_version ...... storage.py
   ├─ 14. (se houver tabelas) ............ storage.py
   │        ├─ ensure_tables                                  CREATE TABLE IF NOT EXISTS
   │        └─ append_table × 3                               metrics → semaforo → runs (por último)
   └─ 15. (se houver output_dir)
            ├─ read_observations ......... storage.py
            ├─ shareable_metrics ......... storage.py         remove mínimo e máximo
            ├─ render_report ............. report.py          monta o HTML
            └─ write_run_folder .......... storage.py         report.html + metrics.csv + semaforo.csv
   ▼
MonitorResult(run_id, metrics, semaforo, report_path)
```

`add_observation` é independente do fluxo acima:

```
add_observation(...) ─► table_names → ensure_tables → append_table("observations")   [storage.py]
```

## Responsabilidade de cada módulo

| Módulo | Responsabilidade | Usa Spark? | Entrada → saída |
|---|---|---|---|
| `api.py` | interface pública, validações e ordem das etapas | apenas para selecionar colunas | parâmetros do usuário → `MonitorResult` |
| `sensitive_columns.py` | regra padrão de colunas sensíveis | não | nomes de colunas → colunas proibidas |
| `profiling.py` | estatísticas descritivas por safra e foto | **sim**, é a única leitura completa da base | DataFrame Spark → pandas longo (agregados) |
| `comparison.py` | referência de cada período e métricas de comparação | apenas `id_churn` | agregados → comparações |
| `traffic_light.py` | aplicação dos limites e definição da cor; independente do restante, reaproveitável em qualquer tabela de indicadores | não | comparações → `semaforo` |
| `storage.py` | esquema e gravação das tabelas, pasta da execução, supressão | apenas para gravar e ler tabelas | DataFrames pandas → Delta / Parquet / CSV |
| `report.py` | montagem do HTML (Python puro; gráficos com plotly opcional) | não | agregados → texto HTML |
| `synthetic.py` | base sintética com drift injetado | sim | parâmetros → DataFrame Spark |

## Fronteira de dados

O ponto central da arquitetura é a fronteira entre o Spark e o pandas:

```
Base completa (Spark, milhões de linhas)
        │  profiling.profile  e  comparison.id_churn
        ▼
Agregados (pandas, milhares de linhas)  ──►  comparison  ──►  traffic_light  ──►  storage / report
```

- Somente `profiling.py` e `comparison.id_churn` leem a base completa, e ambos devolvem
  apenas agregados (contagens, médias, quantis, proporções).
- Nenhuma linha individual, nenhum valor de `id_col` ou de `state_cols` e nenhuma coluna
  sensível atravessa essa fronteira. O `id_col` pode ser uma coluna sensível justamente
  por isso: ele só é usado em joins e contagens dentro do Spark (`comparison.id_churn` e
  `profiling._duplicated_ids`), e `api._validate_columns` impede que ele seja usado como
  feature.
- Do lado do pandas, o volume é pequeno, o que mantém o código simples e sem risco de
  estouro de memória.

## Onde alterar cada coisa

| Necessidade | Arquivo e ponto de alteração |
|---|---|
| Nova métrica descritiva (ex.: curtose) | `profiling.py`, em `_numeric_stats`; a métrica aparece automaticamente em `metrics` |
| Nova regra do semáforo | `comparison.py` (calcular o valor em `compare`), `traffic_light.py` (incluir em `RULES`) e `storage.py` (nova coluna em `COLUMNS["semaforo"]`) |
| Novo termo de coluna sensível | `sensitive_columns.py`, em `SENSITIVE_TOKENS` ou `SENSITIVE_NAMES` |
| Coluna nova numa tabela | `storage.py`, em `COLUMNS` (fonte única do esquema) |
| Visual do relatório | `report.py` (`STYLE` para estilo; funções `_*_section` e `_*_chart` para conteúdo) |
| Novo parâmetro público | `api.py`, nas assinaturas de `monitor_snapshots` e `monitor_safras` |

Após qualquer alteração no pacote:

1. execute os testes: `.venv\Scripts\python.exe -m pytest`;
2. gere novamente o arquivo copiar-e-colar: `.venv\Scripts\python.exe scripts\build_standalone.py`
   (o teste `tests/test_standalone.py` falha se ele estiver desatualizado).

## Arquivos fora do pacote

| Caminho | Papel |
|---|---|
| `scripts/build_standalone.py` | junta os módulos em `dist/drift_monitor_standalone.py`; não participa da execução do monitor |
| `dist/drift_monitor_standalone.py` | versão copiar-e-colar, gerada automaticamente |
| `notebooks/` | demonstrações e notebook de Job para o Databricks |
| `examples/run_local_demo.py` | demonstração local, com tabelas simuladas em Parquet |
| `tests/` | um arquivo de teste por módulo, mais testes ponta a ponta (`test_api.py`) e do arquivo copiar-e-colar |
