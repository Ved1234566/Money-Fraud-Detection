
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="Gold_Transaction_Customer",
    comment="Gold layer - joined customer and transaction data with fraud risk status"
)
def gold_transaction_customer():

    # Read Silver transaction table
    transaction_df = spark.read.table(
        "kafka_streaming_project.kafka.Transaction_S_Table"
    )

    # Read Silver customer table
    customer_df = spark.read.table(
        "workspace.default.customers_s_table"
    )

    # Standardize transaction customer IDs
    transaction_df = transaction_df.withColumn(
        "customer_id",
        F.trim(F.col("customer_id").cast("string"))
    )

    # Standardize customer IDs and remove duplicates
    customer_df = (
        customer_df
        .withColumn(
            "customer_id",
            F.trim(F.col("customer_id").cast("string"))
        )
        .dropDuplicates(["customer_id"])
        .select(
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
    )

    # LEFT JOIN
    gold_df = transaction_df.join(
        customer_df,
        transaction_df.customer_id == customer_df.customer_id,
        "left"
    ).drop(customer_df.customer_id)

    # Transaction limit validation
    gold_df = gold_df.withColumn(
        "withdrawal_status",
        F.when(
            F.col("transaction_limit").isNull(),
            F.lit("CUSTOMER_NOT_FOUND")
        ).when(
            F.col("amount").cast("double") >
            F.col("transaction_limit").cast("double"),
            F.lit("LIMIT_EXCEEDED")
        ).otherwise(
            F.lit("WITHIN_LIMIT")
        )
    )

    return gold_df
