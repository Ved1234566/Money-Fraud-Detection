from html import escape

import mailtrap as mt
from databricks.sdk.runtime import dbutils, spark
from pyspark.sql import functions as F

TABLE = "kafka_streaming_project.kafka.gold_transaction_customer"
THRESHOLD = 10000
RECIPIENT = "dummmymail72@gmail.com"

exceeded = spark.table(TABLE).filter(F.col("amount") > THRESHOLD)
total = exceeded.count()
rows = exceeded.orderBy(F.col("transaction_timestamp").desc()).limit(100).collect()


def fields(r):
    name = " ".join(filter(None, [r["first_name"], r["last_name"]])) or "Unknown"
    return [
        f"{name} ({r['customer_id']})",
        f"{r['currency']} {r['amount']:,.2f}",
        f"{r['merchant_name']} ({r['merchant_category']})",
        r["payment_channel"],
        r["city"],
        f"{r['transaction_timestamp']:%d %b %Y %H:%M}",
        r["transaction_id"],
    ]


headers = ["Customer", "Amount", "Merchant", "Channel", "City", "Time", "Transaction ID"]

if rows:
    data = [fields(r) for r in rows]
    head = "".join(f"<th>{h}</th>" for h in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{escape(str(v))}</td>" for v in row) + "</tr>"
        for row in data
    )
    html = (
        f"<p>{total} transaction(s) above {THRESHOLD:,}. Showing {len(rows)}.</p>"
        f"<table border='1' cellpadding='6' style='border-collapse:collapse'>"
        f"<tr>{head}</tr>{body}</table>"
    )

    mail = mt.Mail(
        sender=mt.Address(email="hello@demomailtrap.co", name="ETL Alert"),
        to=[mt.Address(email=RECIPIENT)],
        subject=f"ETL Alert: {total} transaction(s) above {THRESHOLD:,}",
        text="\n".join(" | ".join(map(str, row)) for row in data),
        html=html,
        category="ETL Alert",
    )
    client = mt.MailtrapClient(token=dbutils.secrets.get("mailtrap", "api_token"))
    print(client.send(mail))
else:
    print("No records exceeded the threshold")
