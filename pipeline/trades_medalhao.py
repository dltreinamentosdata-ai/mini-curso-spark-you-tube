from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------
VOLUME_TRADES = "/Volumes/ws_dl_treinamentos/mini_curso/landing/trades/"


# ---------------------------------------------------------------------------
# BRONZE — trades como chegaram do volume
# ---------------------------------------------------------------------------
@dp.table(
    name="bronze_trades",
    comment="Negociações de ativos como chegaram do volume landing/trades",
)
def bronze_trades():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(VOLUME_TRADES)
        .select(
            "*",
            F.col("_metadata.file_path").alias("arquivo_origem"),
            F.current_timestamp().alias("data_carga"),
        )
    )


# ---------------------------------------------------------------------------
# SILVER — tipos corretos, sem duplicata, um registro por trade_id
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name="silver_trades",
    comment="Negociações tipadas e deduplicadas, uma linha por trade_id",
)
@dp.expect_or_drop("chave_nao_nula", "trade_id IS NOT NULL")
@dp.expect("faixa_amount", "amount > 0")
def silver_trades():
    ultima_carga = Window.partitionBy("trade_id").orderBy(F.col("data_carga").desc())
    return (
        spark.read.table("bronze_trades")
        .select(
            F.col("trade_id").cast("BIGINT").alias("trade_id"),
            F.col("ts").cast("TIMESTAMP").alias("ts"),
            F.col("price").cast("DECIMAL(38,8)").alias("price"),
            F.col("amount").cast("DECIMAL(38,8)").alias("amount"),
            F.col("side").cast("STRING").alias("side"),
            F.col("arquivo_origem"),
            F.col("data_carga"),
        )
        .withColumn("_ordem", F.row_number().over(ultima_carga))
        .filter(F.col("_ordem") == 1)
        .drop("_ordem")
    )


# ---------------------------------------------------------------------------
# GOLD — volume negociado por minuto (UTC) e por side
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name="gold_volume_por_minuto",
    comment="Volume negociado (soma de amount) e quantidade de trades por minuto UTC e por side",
)
def gold_volume_por_minuto():
    return (
        spark.read.table("silver_trades")
        .groupBy(
            F.date_trunc("minute", F.col("ts")).alias("minuto"),
            F.col("side"),
        )
        .agg(
            F.count("*").alias("qtd_trades"),
            F.sum("amount").alias("volume"),
        )
    )
