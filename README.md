# Real-Time Fraud Detection Pipeline

A transaction monitoring pipeline built with Apache Kafka, PySpark, Databricks Lakeflow Spark Declarative Pipelines and Supabase PostgreSQL. It reads transaction events from Kafka, cleans them, joins them with customer data and flags transactions that exceed the customer's limit.

![Pipeline graph in Databricks](images/pipeline_graph.png)

## Tech stack

- Apache Kafka for transaction streaming
- PySpark on Databricks Lakeflow Spark Declarative Pipelines
- Supabase PostgreSQL for customer and transaction data
- Python

## Repository structure

```
├── BRONZE.py          # Kafka to Bronze
├── silver/
│   ├── SILVER.py      # Transaction Silver table and Supabase sink
│   └── SILVER_2.py    # Customer Silver table
├── Gold/
│   └── GOLD.py        # Customer enrichment and limit check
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

## Supabase sink

The sink uses `foreachBatch`. Each batch is deduplicated on `transaction_id`, then left anti joined against the IDs already in Supabase so existing rows aren't inserted again.

## Setup

1. Create the Kafka topic `topic_1`.
2. Create the Supabase connection `supabase_connect_01` with the `customers` and `transactions` tables.
3. Create these Databricks secrets:
   - scope `supabase`: `host`, `user`, `password`
   - scope `kafka`: `bootstrap_server`, `api_key`, `api_secret`
4. Run the `Supa_01` ingestion pipeline.
5. Run the transformation pipeline.

Never commit passwords or API keys to this repository.
