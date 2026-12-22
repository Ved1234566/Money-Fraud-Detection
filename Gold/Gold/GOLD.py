from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="Gold_Transaction_Customer",
    comment="Gold layer - combined transaction and customer data"
)
def gold_transaction_customer():

    transaction_df = spark.read.table(
        "kafka_streaming_project.kafka.Transaction_S_Table"
    )

    customer_df = spark.read.table(
        "workspace.default.customers_s_table"
    )

    customer_df = customer_df.select(
        "customer_id",
        "first_name",
        "last_name",
        "gender",
        "age",
        F.col("city").alias("customer_city"),
        F.col("state").alias("customer_state"),
        F.col("country").alias("customer_country"),
        "annual_income",
        "customer_segment",
        "risk_score",
        "email",
        "transaction_limit"
    )

    gold_df = transaction_df.join(
        customer_df,
        on="customer_id",
        how="left"
    )

    gold_df = gold_df.withColumn(
        "withdrawal_status",
        F.when(F.col("amount") > F.col("transaction_limit"),F.lit("LIMIT_EXCEEDED")).otherwise(F.lit("WITHIN_LIMIT"))
    )

    return gold_df