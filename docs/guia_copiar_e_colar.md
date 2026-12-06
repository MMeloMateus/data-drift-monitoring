# Guia: usar sem Git folder (copiar e colar)

Este guia é para quem não tem acesso a Git folders (Repos) no Databricks, ou não pode
instalar o pacote no cluster. Todo o pacote está num único arquivo:
[`dist/drift_monitor_standalone.py`](../dist/drift_monitor_standalone.py).

## 1. Verificar as bibliotecas do cluster

Execute numa célula:

```python
import importlib.util
for lib in ["pyspark", "pandas", "jinja2", "plotly"]:
    print(lib, "OK" if importlib.util.find_spec(lib) else "AUSENTE")
```

| Biblioteca | Necessária para | Se estiver ausente |
|---|---|---|
| `pyspark`, `pandas` | todo o monitoramento | sempre presentes no Databricks Runtime |
| `jinja2`, `plotly` | apenas o `report.html` | ver seção 3; o restante funciona normalmente |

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

## 3. Sem `jinja2` ou `plotly`

As duas bibliotecas são usadas **apenas** para montar o `report.html`. Sem elas:

- o monitoramento roda normalmente;
- as tabelas Delta (`runs`, `metrics`, `semaforo`, `observations`) são gravadas;
- a pasta da execução recebe `metrics.csv` e `semaforo.csv`, mas não o `report.html`;
- aparece o aviso: *"jinja2/plotly não instalados: report.html não foi gerado"*.

Para ter o HTML, escolha a opção que o ambiente permitir:

| Situação | O que fazer |
|---|---|
| O cluster tem acesso à internet | Numa célula antes de colar o código: `%pip install jinja2 plotly` |
| Sem internet, mas é possível enviar arquivos | Baixe os arquivos `.whl` de `jinja2`, `MarkupSafe` e `plotly` em uma máquina com internet (`pip download jinja2 plotly -d wheels/`), envie-os para um Volume e instale com `%pip install /Volumes/<catalogo>/<esquema>/<volume>/wheels/*.whl` |
| Nenhuma das anteriores | Peça ao administrador do workspace para adicionar `jinja2` e `plotly` como bibliotecas do cluster |

Sem o HTML, o semáforo continua consultável pela tabela `semaforo`, por um dashboard do
Databricks ou pela sala do Genie.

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
