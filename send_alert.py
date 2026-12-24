import mailtrap as mt
from databricks.sdk.runtime import dbutils, spark
from pyspark.sql import functions as F

TABLE = "kafka_streaming_project.kafka.gold_transaction_customer"
THRESHOLD = 10000
RECIPIENT = "dummmymail72@gmail.com"   # your Mailtrap account email

rows = (spark.table(TABLE)
        .filter(F.col("amount") > THRESHOLD)
        .limit(100)
        .collect())

if rows:
    mail = mt.Mail(
        sender=mt.Address(email="hello@demomailtrap.co", name="ETL Alert"),
        to=[mt.Address(email=RECIPIENT)],
        subject=f"ETL Alert: amount exceeded {THRESHOLD}",
        text="\n".join(str(r.asDict()) for r in rows),
        category="ETL Alert",
    )
    client = mt.MailtrapClient(token=dbutils.secrets.get("mailtrap", "api_token"))
    print(client.send(mail))
else:
    print("No records exceeded the threshold")