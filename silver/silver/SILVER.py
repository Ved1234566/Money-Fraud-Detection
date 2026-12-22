
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, BooleanType, TimestampType
)

# --------------------------------------------------
# 1. SILVER TABLE
# --------------------------------------------------

@dp.table(
    name="Transaction_S_Table",
    comment="Silver layer - cleaned and parsed Kafka transaction data"
)

@dp.expect_or_drop("v_transaction_id","transaction_id IS NOT NULL") # v -> means valid
@dp.expect_or_drop("v_customer_id","customer_id IS NOT NULL")  # is not null is a condition for that column 
@dp.expect("v_amount","amount > 0")
@dp.expect_or_drop("v_merchant_id","merchant_id IS NOT NULL")


def silver_transaction():

    b_df = spark.readStream.table(
        "kafka_streaming_project.kafka.Transaction_B_Table_New"
    )

    schema = StructType([
        StructField("transaction_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("card_number", StringType()),
        StructField("merchant_id", StringType()),
        StructField("merchant_name", StringType()),
        StructField("merchant_category", StringType()),
        StructField("amount", DoubleType()),
        StructField("currency", StringType()),
        StructField("transaction_type", StringType()),
        StructField("payment_channel", StringType()),
        StructField("device_id", StringType()),
        StructField("city", StringType()),
        StructField("country", StringType()),
        StructField("transaction_timestamp", TimestampType()),
        StructField("is_international", BooleanType()),
        StructField("status", StringType())
    ])

    silver_df = (
        b_df
        .withColumn(
            "newValue",
            F.from_json(F.col("raw_transaction"), schema)
        )
        .select(
            F.col("newValue.*"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("kafka_timestamp"),
            F.col("ingestion_timestamp")
        )
    )

    silver_df = (
        silver_df
        .filter(F.col("transaction_id").isNotNull())
        .filter(F.col("amount").isNotNull())
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn(
            "card_number",
            F.concat(
                F.lit("************"),
                F.substring(F.col("card_number"), -4, 4)
            )
        )
    )

    return silver_df


# --------------------------------------------------
# 2. SUPABASE JDBC CONNECTION
# --------------------------------------------------

jdbc_host = "aws-1-eu-west-2.pooler.supabase.com"
jdbc_port = "5432"
jdbc_db = "postgres"

jdbc_url = (
    f"jdbc:postgresql://{jdbc_host}:{jdbc_port}/{jdbc_db}?sslmode=require"
)

connection_properties = {
    "user": "postgres.atfvmtisateqezkaezhn",
    "password": dbutils.secrets.get(scope="supabase", key="password"),
    "driver": "org.postgresql.Driver"
}


# --------------------------------------------------
# 3. SUPABASE SINK
# --------------------------------------------------

@dp.foreach_batch_sink(name="supabase_postgres_sink")
def supabase_postgres_sink(df, batch_id):

    if df.isEmpty():
        return

    # Select only columns present in Supabase
    output_df = df.select(
        "transaction_id",
        "customer_id",
        "card_number",
        "merchant_id",
        "merchant_name",
        "merchant_category",
        "amount",
        "currency",
        "transaction_type",
        "payment_channel",
        "device_id",
        "city",
        "country",
        "transaction_timestamp",
        "is_international",
        "status"
    )

    # transaction_id is the primary key in public.transactions: drop
    # duplicates within the batch and skip rows already present in
    # Supabase to avoid unique-constraint violations on replays.
    existing_ids = (
        spark.read
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "(SELECT transaction_id FROM public.transactions)")
        .options(**connection_properties)
        .load()
    )

    output_df = (
        output_df
        .dropDuplicates(["transaction_id"])
        .join(existing_ids, on="transaction_id", how="left_anti")
    )

    if output_df.isEmpty():
        print(f"Batch {batch_id}: no new transactions to send to Supabase")
        return

    (
        output_df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "public.transactions")
        .options(**connection_properties)
        .mode("append")
        .save()
    )

    print(f"Batch {batch_id} successfully sent to Supabase")


# --------------------------------------------------
# 4. SILVER TO SUPABASE FLOW
# --------------------------------------------------

@dp.append_flow(
    target="supabase_postgres_sink",
    name="silver_to_supabase_flow"
)
def silver_to_supabase():

    return spark.readStream.table(
        "kafka_streaming_project.kafka.Transaction_S_Table"
    )
