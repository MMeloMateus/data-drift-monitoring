# Changelog

Formato baseado em [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/); versões seguem [SemVer](https://semver.org/lang/pt-BR/).

## [0.6.0] - 2026-12-06

### Adicionado
- Monitoramento de ids nos dois modos (antes, só entre fotos), com `state_cols`: ids que
  sumiram após uma mudança de estado contam como saída justificada.
- Colunas `ids_lost_justified_pct` e `ids_lost_unjustified_pct` na tabela `semaforo` e regra
  `ids_lost_unjustified_pct` no semáforo.
- Barreira de privacidade explícita: `id_col` pode ser coluna sensível, mas apenas para
  contagens; usá-lo como feature gera erro.
- `make_panel_data`: base sintética genérica em painel.
- Semáforo reaproveitável em qualquer tabela (`classify` com `key_col`/`reference_col`).

### Alterado
- Relatório HTML com novo visual e seletor: "Visão geral" e uma feature por vez.

### Migração
- Tabelas `semaforo` criadas antes desta versão precisam das duas colunas novas
  (`ALTER TABLE ... ADD COLUMNS`, ver `docs/guia_databricks.md`).

## [0.5.0] - 2026-12-06

### Adicionado
- `output_tables`: nome completo (`catalogo.esquema.tabela`) por tabela, para gravar cada tabela no esquema desejado.
- Widget `output_tables_json` no notebook do Job.
- Guia de uso no Databricks (`docs/guia_databricks.md`).

## [0.4.0] - 2026-12-06

### Alterado
- O relatório HTML passa a ser montado em Python puro: `jinja2` deixou de ser dependência.
- `plotly` é opcional: sem ele, o `report.html` é gerado com resumo, alertas e grade do semáforo, sem os gráficos.
- Todo texto vindo de dados ou de usuários é escapado no HTML.

## [0.3.0] - 2026-12-06

### Adicionado
- Versão copiar-e-colar: `dist/drift_monitor_standalone.py`, gerada por `scripts/build_standalone.py`, para uso sem Git folder.
- Guia `docs/guia_copiar_e_colar.md`, incluindo ambientes sem `jinja2`/`plotly`.
- Contexto do problema, público-alvo e critério de sucesso no README.

### Alterado
- `jinja2` e `plotly` passam a ser opcionais: sem eles, o monitoramento roda e apenas o `report.html` não é gerado (com aviso).

## [0.2.0] - 2026-12-06

### Adicionado
- Parâmetro `local_tables_dir` (monitores e `add_observation`): simula as quatro tabelas em Parquet para testes locais, com o mesmo esquema das tabelas Delta.
- `storage.read_table` para ler as tabelas (Delta ou Parquet de teste).

### Alterado
- O esquema usado na gravação passa a vir sempre do DDL de `storage.py` (fonte única), e não da tabela já existente.

## [0.1.0] - 2026-12-06

### Adicionado
- `monitor_snapshots` (fotos empilhadas) e `monitor_safras` (evolução por safra), com referência `previous`, `first` ou valor.
- Métricas descritivas em Spark: contagem, nulos, média, desvio, quantis, distribuição por decil, bin e categoria, média e p1/p99 da raw por bin.
- Comparação com PSI, variação da média, de nulos, do de-para raw/binada e churn de ids.
- Semáforo configurável por feature.
- Tabelas Delta `runs`, `metrics`, `semaforo` e `observations`, com catálogo, esquema e prefixo configuráveis.
- Relatório HTML autocontido e CSVs por execução.
- Regra padrão de colunas sensíveis (cpf, cnpj, rg, documento e derivações).
- Gerador de dados sintéticos com drift injetado, notebooks de demonstração e de Job.
