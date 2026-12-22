
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="Customers_S_Table",
    comment="Silver layer - cleaned customer data"
)
def customers_silver():

    df = spark.read.table(
        "kafka_streaming_project.kafka.customers"
    )

    # 1. Remove records with missing customer IDs
    df = df.filter(
        F.col("customer_id").isNotNull()
    )


    # 3. Convert account date
    df = df.withColumn(
        "account_open_date",
        F.to_date("account_open_date", "yyyy-MM-dd")
    )

    # 4. Mask card number
    df = df.withColumn( "card_number",
        F.concat(F.substring("card_number", -4, 4))
    )

    # 6. Validate age and risk score
    df = df.filter(
        (F.col("age").between(18, 100)) &
        (F.col("risk_score").between(0, 100))
    )

    # 7. Validate spending range
    df = df.filter(
        F.col("preferred_spending_min").isNotNull() &
        F.col("preferred_spending_max").isNotNull() &
        (F.col("preferred_spending_min") <=F.col("preferred_spending_max"))
    )

    return df
