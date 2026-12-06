# Guia: usar sem Git folder (copiar e colar)

Este guia é para quem não tem acesso a Git folders (Repos) no Databricks, ou não pode
instalar o pacote no cluster. Todo o pacote está num único arquivo:
[`dist/drift_monitor_standalone.py`](../dist/drift_monitor_standalone.py).

## 1. Verificar as bibliotecas do cluster

Execute numa célula:

```python
import importlib.util
for lib in ["pyspark", "pandas", "plotly"]:
    print(lib, "OK" if importlib.util.find_spec(lib) else "AUSENTE")
```

| Biblioteca | Necessária para | Se estiver ausente |
|---|---|---|
| `pyspark`, `pandas` | todo o monitoramento | sempre presentes no Databricks Runtime |
| `plotly` | apenas os gráficos do `report.html` | ver seção 3; o restante, inclusive o HTML, funciona normalmente |

## 2. Colar e executar

1. No GitHub, abra `dist/drift_monitor_standalone.py` e clique em **Raw** (ou no botão de
   copiar). Copie todo o conteúdo.
2. No Databricks, crie um notebook Python e cole o conteúdo numa célula.
3. Execute a célula. Nada é calculado nesse momento: apenas as funções são definidas.
4. Numa nova célula, chame o monitor:

```python
result = monitor_snapshots(
    "catalogo.esquema.tabela_empilhada",
    monitor_name="fs_pf",
    safra_col="safra",
    snapshot_col="dt_foto",
    features=["score_bureau", "qtd_consultas"],
    binned={"renda": "renda_bin"},
    categorical=["uf"],
    id_col="cpf_hash",
    output_catalog="risco", output_schema="monitoring", table_prefix="fs_pf",
    output_dir="/Volumes/risco/monitoring/arquivos/fs_pf",
)
display(result.semaforo)
```

**Alternativa ao colar:** importe o arquivo como notebook (menu *Import* do workspace,
opção *File*) e, no seu notebook, execute `%run ./drift_monitor_standalone` (ajuste o
caminho relativo). As funções ficam disponíveis do mesmo jeito.

**Atualizações:** quando sair uma versão nova, copie o arquivo de novo. A versão em uso
aparece na primeira linha do arquivo e na variável `__version__`.

## 3. Sem `plotly` (e sem `jinja2`)

O código não usa `jinja2`: o HTML é montado em Python puro. Basta `pyspark` e `pandas`,
presentes em qualquer Databricks Runtime.

O `plotly` é usado **apenas** para os gráficos. Sem ele:

- o monitoramento roda normalmente;
- as tabelas Delta (`runs`, `metrics`, `semaforo`, `observations`) são gravadas;
- a pasta da execução recebe `report.html`, `metrics.csv` e `semaforo.csv`;
- o `report.html` traz o resumo da execução, os alertas e a grade do semáforo; no lugar
  dos gráficos aparece o aviso *"Gráficos indisponíveis: a biblioteca plotly não está
  instalada"*.

Para ter os gráficos, escolha a opção que o ambiente permitir:

| Situação | O que fazer |
|---|---|
| O cluster tem acesso à internet | Numa célula antes de colar o código: `%pip install plotly` |
| Sem internet, mas é possível enviar arquivos | Baixe o `.whl` do `plotly` (e dependências) em uma máquina com internet (`pip download plotly -d wheels/`), envie para um Volume e instale com `%pip install /Volumes/<catalogo>/<esquema>/<volume>/wheels/*.whl` |
| Nenhuma das anteriores | Peça ao administrador do workspace para adicionar `plotly` como biblioteca do cluster |

## 4. Testar antes de usar com dados reais

O arquivo inclui o gerador de dados sintéticos. Para conferir que tudo funciona:

```python
dados = make_credit_data(spark, n_safras=6, n_snapshots=3, n_per_safra=2000)
teste = monitor_snapshots(
    dados, "teste_colar", "safra", "dt_foto", ["score_bureau", "qtd_consultas"],
    binned={"renda": "renda_bin"},
    thresholds={"default": {"bin_mean_pct": (0.05, 0.10)}},
)
display(teste.semaforo[teste.semaforo["cor"] == "vermelho"])
```

O resultado esperado é `qtd_consultas` e `renda` (binada) em vermelho na última foto.
Sem `output_catalog`/`output_dir`, nada é gravado: é apenas um teste em memória.
