from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, sum as _sum, avg, count, when
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType

#Configuração do PostgreSQL#
PG_URL = "jdbc:postgresql://postgres:5432/coinbase"
PG_PROPERTIES = {
    "user": "user",
    "password": "password",
    "driver": "org.postgresql.Driver"
}
#Nomes das novas tabelas
PG_TABLE_BTC = "btc_trades_1min"
PG_TABLE_ETH = "eth_trades_1min"

# --- Schema dos Dados do Kafka --- #
schema = StructType([
    StructField("product_id", StringType(), True),
    StructField("price", FloatType(), True),
    StructField("size", FloatType(), True),
    StructField("time", StringType(), True) 
])

def write_batch_to_postgres(df_batch, epoch_id, table_name):
    """
    Função de callback genérica para escrever um micro-batch numa tabela específica.
    """
    print(f"Escrevendo batch {epoch_id} na tabela {table_name}...")
    
    #Remove a coluna product_id, pois já está implícita na tabela
    #(Opcional, mas pode deixar a tabela mais limpa)
    df_to_write = df_batch.drop("product_id") 

    df_to_write.write \
      .jdbc(url=PG_URL,
            table=table_name,
            mode="append",
            properties=PG_PROPERTIES)
    
    print(f"Batch {epoch_id} escrito com sucesso na tabela {table_name}.")
    df_batch.show(truncate=False) #Mostra o DF original (com product_id)


#Ponto de Entrada Principal#
if __name__ == "__main__":
    print("Iniciando o Processador Spark Streaming (BTC/ETH Separados)...")

    spark = SparkSession.builder \
        .appName("CoinbaseStreamProcessorSeparate") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("ERROR")

    #Ler o Stream do Kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9093") \
        .option("subscribe", "coinbase_trades") \
        .load()

    #Transformar os dados do Kafka
    trades_df = kafka_df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    #Adicionar coluna 'timestamp' e 'total_value'
    trades_with_timestamp = trades_df \
        .withColumn("timestamp", col("time").cast(TimestampType())) \
        .withColumn("total_value", col("price") * col("size"))

    #Definir a 'marca d'água' (watermark) 
    trades_with_watermark = trades_with_timestamp.withWatermark("timestamp", "5 minutes") 

    #Filtrar POR TIPO
    btc_df = trades_with_watermark.filter(col("product_id") == "BTC-USD")
    eth_df = trades_with_watermark.filter(col("product_id") == "ETH-USD")
    #FIM DO FILTRO

    #Lógica de Agregação 
    def aggregate_trades(input_df):
        return input_df.groupBy(
                col("product_id"), #product_id para manter a coluna
                window(col("timestamp"), "1 minute")
            ) \
            .agg(
                _sum("total_value").alias("sum_total_value"),
                _sum("size").alias("total_volume"),
                count("*").alias("num_trades")
            ) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("product_id"), #Manter product_id para referência
                when(col("total_volume") > 0, col("sum_total_value") / col("total_volume"))
                    .otherwise(0.0) 
                    .alias("avg_price"),
                col("total_volume").alias("volume"),
                col("sum_total_value").alias("total_value_usd"), #Selecionar valor total
                col("num_trades")
            )
    
    
    #Aplicar Agregação Separadamente para cada df
    btc_agg_df = aggregate_trades(btc_df)
    eth_agg_df = aggregate_trades(eth_df)

    #Definir Saídas Separadas (Sinks)
    
    #Sink para BTC
    btc_query = btc_agg_df \
        .writeStream \
        .outputMode("update") \
        .trigger(processingTime='1 minute') \
        .foreachBatch(lambda df, epochId: write_batch_to_postgres(df, epochId, PG_TABLE_BTC)) \
        .start()

    #Sink para ETH
    eth_query = eth_agg_df \
        .writeStream \
        .outputMode("update") \
        .trigger(processingTime='1 minute') \
        .foreachBatch(lambda df, epochId: write_batch_to_postgres(df, epochId, PG_TABLE_ETH)) \
        .start()

    print("Queries de streaming (BTC e ETH) iniciadas. Aguardando dados...")
    
    spark.streams.awaitAnyTermination()