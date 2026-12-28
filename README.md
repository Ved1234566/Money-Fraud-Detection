# Real-Time Fraud Detection Pipeline

A transaction monitoring pipeline built with Apache Kafka, PySpark, Databricks Lakeflow Spark Declarative Pipelines and Supabase PostgreSQL. It reads transaction events from Kafka, cleans them, joins them with customer data, flags transactions that exceed the customer's limit and sends an email alert for large amounts.

## 🎬 Project Demo

Watch the animated walkthrough of my Real-Time Fraud Detection Pipeline.


https://github.com/user-attachments/assets/c54c8e59-5a0a-466e-bd72-1eecbbbb2fda



## Tech stack

- Apache Kafka (Confluent) for transaction streaming
- PySpark on Databricks Lakeflow Spark Declarative Pipelines
- Supabase PostgreSQL for customer and transaction data
- Databricks Jobs to run the pipeline and then the alert
- Databricks Secrets for credentials
- Mailtrap Python SDK for email alerts
- Python

## Repository structure

```
├── BRONZE.py          # Kafka to Bronze
├── silver/
│   ├── SILVER.py      # Transaction Silver table and Supabase sink
│   └── SILVER_2.py    # Customer Silver table
├── Gold/
│   └── GOLD.py        # Customer enrichment and limit check
├── alerts/
│   └── send_alert.py  # Email alert, runs outside the pipeline
├── images/
└── README.md
```

## Data flow

| Layer | Table | What it does |
|---|---|---|
| Bronze | `Transaction_B_Table_NEW` | Stores the Kafka key, raw JSON, topic, partition, offset and timestamps |
| Silver | `Transaction_S_Table` | Parses JSON with an explicit schema and masks card numbers to the last 4 digits |
| Silver | `Customers_S_Table` | Filters customers, converts `account_open_date` to a date and keeps the last 4 card digits |
| Gold | `Gold_Transaction_Customer` | Left joins transactions to customers on `customer_id` |
| Sink | `public.transactions` (Supabase) | Receives Silver transactions over JDBC |

Customer data is loaded from Supabase by a separate ingestion pipeline, `Supa_01`.

## Data quality rules

Transactions:

- Rows with a null `transaction_id`, `customer_id`, `merchant_id` or `amount` are dropped.
- `amount > 0` is tracked as a warning, so failing rows are kept.

Customers must have:

- a `customer_id`
- an `age` from 18 to 100
- a `risk_score` from 0 to 100
- a minimum preferred spend no higher than the maximum

## Limit check

The Gold table adds a `withdrawal_status` column:

- `LIMIT_EXCEEDED` when `amount` is greater than `transaction_limit`
- `WITHIN_LIMIT` otherwise

## Email alerts

`alerts/send_alert.py` reads the Gold table, picks the 100 most recent rows where `amount` is above 10,000 and emails them through Mailtrap. This fixed threshold is separate from the `withdrawal_status` limit check.

The email is an HTML table with a plain text fallback. The subject and first line give the total number of matching transactions.

| Column | Source |
|---|---|
| Customer | `first_name`, `last_name`, `customer_id` |
| Amount | `currency`, `amount` |
| Merchant | `merchant_name`, `merchant_category` |
| Channel | `payment_channel` |
| City | `city` |
| Time | `transaction_timestamp` |
| Transaction ID | `transaction_id` |

It runs as a Databricks Job with two tasks:

| Task | Type | Runs |
|---|---|---|
| `run_pipeline` | Pipeline | The transformation pipeline |
| `send_alert` | Python script | `send_alert.py`, after `run_pipeline` |

The `send_alert` task needs `mailtrap` in its environment dependencies. The script stays out of the pipeline source folder because it sends email and defines no tables.

Known limits:

- Every run resends all matching rows, including ones already reported.
- A transaction with no matching customer shows the name as `Unknown`.
- The threshold compares raw amounts, so INR and USD are treated the same.
- The Mailtrap demo sender (`hello@demomailtrap.co`) only delivers to the Mailtrap account owner's address.

## Supabase sink

The sink uses `foreachBatch`. Each batch is deduplicated on `transaction_id`, then left anti joined against the IDs already in Supabase so existing rows aren't inserted again.

## Setup

1. Create the Kafka topic `topic_1`.
2. Create the Supabase connection `supabase_connect_01` with the `customers` and `transactions` tables.
3. Create these Databricks secrets:
   - scope `supabase`: `host`, `user`, `password`
   - scope `kafka`: `bootstrap_server`, `api_key`, `api_secret`
   - scope `mailtrap`: `api_token`
4. Run the `Supa_01` ingestion pipeline.
5. Create the Job with the two tasks above, set the recipient in `send_alert.py` and run it.

Never commit passwords or API keys to this repository.
