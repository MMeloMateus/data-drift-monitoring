# Guia de uso no Databricks

Este guia descreve, passo a passo, como colocar o `drift_monitor` em operação num workspace
Databricks: da primeira execução com dados sintéticos até o Job que roda após cada carga e
a consulta dos resultados no Genie.

O guia cobre os dois caminhos de instalação: **com Git folder** e **sem Git folder**
(copiar e colar um único arquivo). Ver passo 2 e, para o Job, o passo 6.

## 1. Pré-requisitos

| Item | Detalhe |
|---|---|
| Databricks Runtime | 13.3 LTS ou superior (as tabelas usam `CLUSTER BY`) |
| Unity Catalog | catálogo e esquema onde as tabelas do monitor serão criadas |
| Volume (opcional) | pasta para `report.html` e CSVs, ex.: `/Volumes/risco/monitoring/arquivos` |
| `plotly` (opcional) | apenas para os gráficos do HTML; sem ele, o HTML sai sem gráficos |

Permissões necessárias para o usuário (ou *service principal*) que executa o monitor:

```sql
GRANT USE CATALOG ON CATALOG risco TO `analistas_risco`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA risco.monitoring TO `analistas_risco`;
GRANT SELECT ON TABLE risco.features.fs_pf_empilhada TO `analistas_risco`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME risco.monitoring.arquivos TO `analistas_risco`;
```

As tabelas são criadas automaticamente na primeira execução (`CREATE TABLE IF NOT EXISTS`);
não é preciso criá-las antes.

## 2. Disponibilizar o código

**Com Git folder (recomendado).** Em *Workspace → Create → Git folder*, informe a URL do
repositório. Os notebooks em `notebooks/` já adicionam a raiz do repositório ao `sys.path`.
Num notebook próprio, fora da pasta `notebooks/`, ajuste o caminho:

```python
import sys
sys.path.append("/Workspace/Users/<seu_usuario>/data-drift-monitoring")
from drift_monitor import monitor_snapshots, monitor_safras, add_observation
```

**Sem Git folder (copiar e colar).** Todo o pacote está num único arquivo,
`dist/drift_monitor_standalone.py`, que dispensa Git folder e instalação no cluster:

1. no GitHub, abra o arquivo, clique em **Raw** e copie todo o conteúdo;
2. no Databricks, cole o conteúdo numa célula de notebook e execute-a: as funções
   `monitor_snapshots`, `monitor_safras`, `add_observation` e `make_credit_data` passam a
   existir no notebook;
3. alternativa recomendada para uso recorrente: importe o arquivo como notebook
   (*Workspace → Import → File*), por exemplo em `/Shared/drift_monitor_standalone`, e,
   em cada notebook que usar o monitor, execute numa célula própria:

```python
%run /Shared/drift_monitor_standalone
```

Os demais passos deste guia valem para os dois caminhos; onde houver diferença, ela está
indicada. Detalhes adicionais (bibliotecas, ambiente sem `plotly`) estão em
[`guia_copiar_e_colar.md`](guia_copiar_e_colar.md).

Para ter gráficos no HTML, execute antes, numa célula própria: `%pip install plotly`.

## 3. Primeira execução: dados sintéticos

Abra `notebooks/01_demo_snapshots.py` e execute-o com os widgets vazios. Nada é gravado: o
resultado fica apenas na memória do notebook. O esperado é:

- `qtd_consultas` em vermelho na última foto (aumento de nulos);
- `renda` binada em vermelho na última foto (mudança no de-para);
- `cpf_hash` em amarelo (parte dos ids sumiu);
- demais features em verde.

Preenchendo os widgets `output_catalog`, `output_schema` e `output_dir`, o mesmo notebook
grava as tabelas e o HTML, o que permite validar as permissões do passo 1.

## 4. Executar sobre a sua tabela

```python
result = monitor_snapshots(
    "risco.features.fs_pf_empilhada",      # nome da tabela: registra a versão Delta lida
    monitor_name="fs_pf",
    safra_col="safra",
    snapshot_col="dt_foto",
    features=["score_bureau", "qtd_consultas"],
    binned={"renda": "renda_bin"},
    categorical=["uf"],
    id_col="cpf_hash",
    sensitive_cols=["nome_cliente"],
    output_catalog="risco", output_schema="monitoring", table_prefix="fs_pf",
    output_dir="/Volumes/risco/monitoring/arquivos/fs_pf",
)
display(result.semaforo[result.semaforo["cor"] != "verde"])
```

Recomendações:

- informe a **tabela pelo nome** (texto), e não um DataFrame: assim a versão Delta lida fica
  registrada em `runs.source_delta_version`, o que permite reproduzir a execução com
  *time travel*;
- use um `monitor_name` estável por base monitorada: ele agrupa o histórico nas tabelas;
- declare em `sensitive_cols` qualquer coluna sensível que não siga a regra padrão
  (`cpf`, `cnpj`, `rg`, `documento` e variações).

## 5. Onde as tabelas são gravadas

Por padrão, as quatro tabelas ficam no mesmo esquema:

```
<output_catalog>.<output_schema>.<table_prefix>_runs
<output_catalog>.<output_schema>.<table_prefix>_metrics
<output_catalog>.<output_schema>.<table_prefix>_semaforo
<output_catalog>.<output_schema>.<table_prefix>_observations
```

Para gravar uma ou mais tabelas em outro catálogo ou esquema, informe o nome completo em
`output_tables`. As tabelas não listadas seguem o padrão acima:

```python
monitor_snapshots(
    ...,
    output_catalog="risco", output_schema="monitoring", table_prefix="fs_pf",
    output_tables={"observations": "risco.governanca.drift_observacoes"},
)
```

Também é possível definir as quatro tabelas apenas por `output_tables`, sem
`output_catalog`, `output_schema` e `table_prefix`:

```python
output_tables={
    "runs": "risco.auditoria.drift_runs",
    "metrics": "risco.monitoring.drift_metrics",
    "semaforo": "risco.monitoring.drift_semaforo",
    "observations": "risco.governanca.drift_observacoes",
}
```

Use o **mesmo destino** em `monitor_snapshots`, `monitor_safras` e `add_observation`; caso
contrário, as observações não aparecem no relatório.

## 6. Automatizar com um Job

1. Em *Workflows → Jobs → Create job*, crie uma tarefa do tipo *Notebook* apontando para
   `notebooks/job_monitor_snapshots.py` (no Git folder).
2. Preencha os parâmetros da tarefa (os nomes são os widgets do notebook):

| Parâmetro | Exemplo |
|---|---|
| `source_table` | `risco.features.fs_pf_empilhada` |
| `monitor_name` | `fs_pf` |
| `safra_col` / `snapshot_col` | `safra` / `dt_foto` |
| `features` | `score_bureau,qtd_consultas` |
| `binned_json` | `{"renda": "renda_bin"}` |
| `categorical` | `uf` |
| `id_col` | `cpf_hash` |
| `sensitive_cols` | `nome_cliente` |
| `reference` | `previous` |
| `thresholds_json` | `{"default": {"psi": [0.1, 0.25]}}` |
| `output_catalog` / `output_schema` / `table_prefix` | `risco` / `monitoring` / `fs_pf` |
| `output_tables_json` (opcional) | `{"observations": "risco.governanca.drift_observacoes"}` |
| `output_dir` | `/Volumes/risco/monitoring/arquivos/fs_pf` |

3. Em *Schedules & Triggers*, escolha **Table update** e selecione a tabela empilhada: o
   monitor roda sempre que uma nova foto é gravada. Se o trigger não estiver disponível,
   agende o Job logo após o horário da carga.
4. Opcional: em *Notifications*, cadastre os e-mails que devem ser avisados em caso de
   falha do Job.

O notebook do Job imprime ao final o `run_id`, a quantidade de vermelhos e o caminho do
relatório.

**Job sem Git folder.** O notebook `notebooks/job_monitor_snapshots.py` importa o pacote a
partir do Git folder. Sem Git folder:

1. importe `dist/drift_monitor_standalone.py` como notebook (passo 2), por exemplo em
   `/Shared/drift_monitor_standalone`;
2. importe também `notebooks/job_monitor_snapshots.py` (*Workspace → Import → File*);
3. nesse notebook do Job, apague apenas as duas linhas `sys.path.append(...)` e
   `from drift_monitor import monitor_snapshots` e insira, antes dessa célula, uma célula
   nova contendo somente `%run /Shared/drift_monitor_standalone`;
4. crie o Job apontando para esse notebook, com os mesmos parâmetros da tabela acima.

## 7. Consultar os resultados

**Relatório HTML.** Fica em `<output_dir>/<monitor_name>/<data>_<run_id>/report.html`. Baixe
o arquivo pelo Catalog Explorer (aba do Volume) e abra no navegador; ele funciona offline e
pode ser enviado a stakeholders.

**Tabelas, via SQL.** Alertas da última execução de um monitor:

```sql
SELECT s.safra, s.snapshot, s.feature, s.feature_kind, s.cor, s.triggered_by, s.psi
FROM risco.monitoring.fs_pf_semaforo s
WHERE s.run_id = (
  SELECT run_id FROM risco.monitoring.fs_pf_runs
  WHERE monitor_name = 'fs_pf' ORDER BY run_ts DESC LIMIT 1
)
  AND s.cor IN ('amarelo', 'vermelho')
ORDER BY s.cor DESC, s.psi DESC;
```

Histórico de execuções, com a versão Delta lida em cada uma:

```sql
SELECT run_ts, monitor_name, source, source_delta_version, rows_in, run_user
FROM risco.monitoring.fs_pf_runs
ORDER BY run_ts DESC;
```

## 8. Monitorar ids que somem da base

Com `id_col`, o monitor conta, para cada período, a fração de ids da referência que não
aparecem mais (`ids_lost_pct`) e de ids novos (`ids_new_pct`). Funciona nos dois modos:
entre safras de uma mesma foto (bases em painel, em que os mesmos ids aparecem mês a mês)
e entre fotos de uma mesma safra.

Para separar saídas esperadas de saídas inesperadas, informe em `state_cols` uma ou mais
colunas de estado. Se o valor de alguma delas mudou no histórico do id antes da saída
(qualquer mudança, de qualquer tipo, ex.: `3` para `7`), a saída conta como justificada:

```python
monitor_safras(
    "risco.features.base_mensal", "base_mensal", safra_col="mes_ref",
    features=["valor"], id_col="id_entidade", state_cols=["estado"],
    thresholds={"default": {"ids_lost_unjustified_pct": (0.01, 0.02)}},
)
```

O relatório ganha o quadro "Ids que sumiram e surgiram", e a tabela `semaforo` as colunas
`ids_lost_justified_pct` e `ids_lost_unjustified_pct`.

**Privacidade.** O `id_col` pode ser uma coluna sensível (CPF, CNPJ, documento): é usado
apenas dentro do Spark para contagens, e nenhum valor de id ou de estado é gravado ou
exibido. Usar o id como feature gera erro.

**Tabelas criadas em versões anteriores à 0.6.0** não têm as duas colunas novas. Antes da
primeira execução com esta versão, acrescente-as:

```sql
ALTER TABLE risco.monitoring.fs_pf_semaforo
  ADD COLUMNS (ids_lost_justified_pct DOUBLE, ids_lost_unjustified_pct DOUBLE);
```

## 9. Registrar observações

Quando um drift tem explicação conhecida (troca de fornecedor, mudança de regra, reprocesso
planejado), registre-a. Ela passa a aparecer nos relatórios seguintes e fica disponível
para o Genie:

```python
add_observation(
    "Reprocesso do bureau em 2025-01: nova versão do score.",
    author="analista.risco",
    monitor_name="fs_pf",
    feature="score_bureau",
    snapshot="2025-01-05",
    output_catalog="risco", output_schema="monitoring", table_prefix="fs_pf",
)
```

## 10. Sala do Genie

1. Em *Genie → New*, adicione as tabelas `runs`, `metrics`, `semaforo` e `observations`.
2. As colunas já têm descrição (`COMMENT`), que o Genie usa para interpretar as perguntas.
3. Sugestão de instruções gerais para a sala: *"A tabela semaforo compara cada foto com a
   foto de referência da mesma safra. cor = vermelho indica alteração relevante. Use runs
   para saber quando cada execução ocorreu e observations para eventos conhecidos."*
4. Exemplos de perguntas: *"O que mudou na base fs_pf na última foto?"*, *"Quais features
   ficaram vermelhas nos últimos três meses?"*, *"Existe observação registrada para
   score_bureau?"*

## 11. Problemas comuns

| Mensagem | Causa e solução |
|---|---|
| `Colunas sensíveis não podem ser analisadas` | uma coluna declarada segue a regra de colunas sensíveis; remova-a da chamada |
| `Categóricas com mais de 30 categorias` | use uma versão binada da coluna em `binned` |
| `reference='...' não existe` | o valor informado em `reference` não está na coluna de safra/foto |
| `Informe output_catalog, output_schema e table_prefix juntos` | informe os três, nenhum, ou use `output_tables` |
| `PERMISSION_DENIED` ao gravar | revise as permissões do passo 1 para o esquema de destino |
| HTML sem gráficos | `plotly` não está instalado no cluster; ver passo 2 |
| `... não pode ser feature nem coluna de safra/foto` | `id_col` e `state_cols` servem apenas para contagens; remova-os de `features`/`categorical` |
| `state_cols exige id_col` | informe `id_col` junto com `state_cols` |
