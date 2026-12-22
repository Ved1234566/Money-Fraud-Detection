
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import col, current_timestamp

@dp.table(
    name="Transaction_B_Table_NEW",
    comment="Bronze layer - raw transaction data from Confluent Kafka"
)
def Broneze_transaction():

    BOOTSTRAP_SERVER = "pkc-61****3.*********************2"

    API_KEY = "*******************"
    API_SECRET = "********************************"

    topic = "topic_1"

    jaas_config = (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{API_KEY}" '
        f'password="{API_SECRET}";'
    )

    df_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVER)
        .option("subscribe", topic)
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", jaas_config)
        .option("startingOffsets", "earliest")
        .load()
    )

    # Convert Kafka binary columns into readable strings
    bronze_df = df_stream.select(
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_transaction"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingestion_timestamp")
    )

    return bronze_df
