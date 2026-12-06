# Changelog

Formato baseado em [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/); versões seguem [SemVer](https://semver.org/lang/pt-BR/).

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
