"""Geradores de dados sintéticos, com drift injetado em pontos conhecidos.

Servem para demonstração (HTML de exemplo) e para os testes ponta a ponta. O monitor
não depende de domínio: os exemplos usam crédito e uma base genérica em painel apenas
para ilustrar.

* ``make_credit_data``: base empilhada (cada foto ``dt_foto`` contém de novo todas as
  safras), para o modo fotos;
* ``make_panel_data``: os mesmos ids observados mês a mês, para o monitoramento de ids
  no modo safras.

Drift injetado em ``make_credit_data``:

======================  ==============================================================
Coluna                  Comportamento
======================  ==============================================================
``renda``               estável
``renda_bin``           a régua de corte dos bins muda na última foto (de-para)
``score_bureau``        média sobe 15% a partir da 8ª safra (em todas as fotos)
``qtd_consultas``       25% de nulos na última foto (recálculo)
``uf``                  mix muda levemente a partir da 6ª safra
``idade``               estável
``cpf_hash``            2% dos ids somem na última foto
``nome_cliente``        coluna sensível, para demonstrar o descarte
======================  ==============================================================
"""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

DRIFT_SAFRA_INDEX = 7  # 8ª safra (índice começa em 0)
UF_SHIFT_SAFRA_INDEX = 5


def _renda_bin(renda: Column, edges: list[float]) -> Column:
    """Converte a renda em faixas ``faixa_1``..``faixa_N`` segundo as bordas dadas."""
    label = F.lit(f"faixa_{len(edges) + 1}")
    for i, edge in reversed(list(enumerate(edges, start=1))):
        label = F.when(renda < edge, F.lit(f"faixa_{i}")).otherwise(label)
    return label


def make_credit_data(
    spark: SparkSession,
    n_safras: int = 12,
    n_snapshots: int = 3,
    n_per_safra: int = 2000,
    seed: int = 42,
) -> DataFrame:
    """Gera uma base empilhada de crédito com drift conhecido.

    Args:
        spark: sessão Spark.
        n_safras: quantidade de safras mensais, a partir de 2024-01.
        n_snapshots: quantidade de fotos empilhadas (a última recebe o drift de recálculo).
        n_per_safra: clientes por safra.
        seed: semente para reprodutibilidade.

    Returns:
        DataFrame com ``dt_foto, safra, cpf_hash, nome_cliente, renda, renda_bin,
        score_bureau, qtd_consultas, idade, uf``.
    """
    safra_idx = (F.col("id") / n_per_safra).cast("int")
    uf_rand = F.col("uf_rand")  # materializado antes: cada F.rand() reavaliado geraria outro número
    uf_sp_share = F.when(safra_idx >= UF_SHIFT_SAFRA_INDEX, 0.50).otherwise(0.40)
    base = spark.range(n_safras * n_per_safra).withColumn("uf_rand", F.rand(seed + 4)).select(
        F.col("id"),
        safra_idx.alias("safra_idx"),
        F.date_format(F.add_months(F.lit("2024-01-01").cast("date"), safra_idx), "yyyy-MM").alias("safra"),
        F.substring(F.sha2(F.concat(F.lit("cliente-"), F.col("id").cast("string")), 256), 1, 16).alias("cpf_hash"),
        F.concat(F.lit("Cliente "), F.col("id").cast("string")).alias("nome_cliente"),
        F.round(F.exp(F.lit(8.0) + 0.6 * F.randn(seed)), 2).alias("renda"),
        (F.lit(600.0) + 60 * F.randn(seed + 1)
         + F.when(safra_idx >= DRIFT_SAFRA_INDEX, 90.0).otherwise(0.0)).alias("score_bureau"),
        F.floor(F.rand(seed + 2) * 10).cast("int").alias("qtd_consultas"),
        (F.lit(18) + F.floor(F.rand(seed + 3) * 60)).cast("int").alias("idade"),
        F.when(uf_rand < uf_sp_share, "SP")
        .when(uf_rand < uf_sp_share + 0.20, "MG")
        .when(uf_rand < uf_sp_share + 0.35, "RJ")
        .when(uf_rand < uf_sp_share + 0.45, "PR")
        .otherwise("BA").alias("uf"),
        F.rand(seed + 5).alias("rand_drop"),
        F.rand(seed + 6).alias("rand_null"),
    )

    snapshots = spark.createDataFrame(
        [(i, f"2025-{i + 1:02d}-05") for i in range(n_snapshots)], ["snapshot_idx", "dt_foto"]
    )
    is_last = F.col("snapshot_idx") == n_snapshots - 1
    stacked = base.crossJoin(snapshots).filter(~(is_last & (F.col("rand_drop") < 0.02)))

    return stacked.select(
        "dt_foto",
        "safra",
        "cpf_hash",
        "nome_cliente",
        "renda",
        F.when(is_last, _renda_bin(F.col("renda"), [2000, 4000, 6000, 10000]))
        .otherwise(_renda_bin(F.col("renda"), [1500, 3000, 5000, 8000])).alias("renda_bin"),
        "score_bureau",
        F.when(is_last & (F.col("rand_null") < 0.25), F.lit(None).cast("int"))
        .otherwise(F.col("qtd_consultas")).alias("qtd_consultas"),
        "idade",
        "uf",
    )


PANEL_UNJUSTIFIED_MONTH = 8  # 9º mês: parte dos ids some sem mudança de estado


def make_panel_data(
    spark: SparkSession,
    n_months: int = 12,
    n_ids: int = 3000,
    seed: int = 7,
) -> DataFrame:
    """Gera uma base em painel (os mesmos ids observados mês a mês), de domínio genérico.

    Serve para demonstrar o monitoramento de ids no modo safras (uma única foto):

    * cerca de 5% dos ids têm uma **mudança de estado** (``estado`` passa de um número
      para outro) num mês aleatório e deixam de aparecer no mês seguinte: saídas
      **com justificativa**;
    * cerca de 3% dos ids deixam de aparecer no 9º mês **sem mudança de estado**: saídas
      **sem justificativa**, que o semáforo deve apontar;
    * ``valor`` e ``canal`` são estáveis.

    Returns:
        DataFrame com ``mes_ref, id_entidade, estado, valor, canal``.
    """
    ids = spark.range(n_ids).select(
        F.col("id"),
        F.substring(F.sha2(F.concat(F.lit("entidade-"), F.col("id").cast("string")), 256), 1, 16).alias("id_entidade"),
        (F.floor(F.rand(seed) * 3) + 1).cast("int").alias("estado_inicial"),
        F.rand(seed + 1).alias("r_saida"),
        (F.lit(2) + F.floor(F.rand(seed + 2) * (n_months - 4))).cast("int").alias("mes_mudanca"),
    )
    months = spark.range(n_months).select(F.col("id").cast("int").alias("m"))
    with_state_change = F.col("r_saida") < 0.05
    unjustified = (F.col("r_saida") >= 0.05) & (F.col("r_saida") < 0.08)
    panel = ids.crossJoin(months).where(
        ~(with_state_change & (F.col("m") > F.col("mes_mudanca")))
        & ~(unjustified & (F.col("m") >= PANEL_UNJUSTIFIED_MONTH))
    )
    return panel.select(
        F.date_format(F.add_months(F.lit("2024-01-01").cast("date"), F.col("m")), "yyyy-MM").alias("mes_ref"),
        "id_entidade",
        F.when(with_state_change & (F.col("m") >= F.col("mes_mudanca")), F.col("estado_inicial") + 3)
        .otherwise(F.col("estado_inicial")).alias("estado"),
        F.round(F.exp(F.lit(5.0) + 0.5 * F.randn(seed + 3)), 2).alias("valor"),
        F.when(F.rand(seed + 4) < 0.6, "digital").otherwise("presencial").alias("canal"),
    )
