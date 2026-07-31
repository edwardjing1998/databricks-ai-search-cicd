import argparse

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Create governed learning data")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--source-schema", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.getOrCreate()

    source_schema = f"{args.catalog}.{args.source_schema}"
    knowledge_table = f"{source_schema}.knowledge_content"
    usage_table = f"{source_schema}.customer_usage_summary"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {source_schema}")

    knowledge_schema = StructType(
        [
            StructField("document_id", StringType(), False),
            StructField("domain", StringType(), False),
            StructField("title", StringType(), False),
            StructField("body", StringType(), False),
            StructField("category", StringType(), False),
            StructField("effective_date", StringType(), True),
            StructField("source_system", StringType(), False),
            StructField("source_reference", StringType(), False),
            StructField("access_level", StringType(), False),
            StructField("customer_id", StringType(), True),
            StructField("customer_contact", StringType(), True),
            StructField("billing_address", StringType(), True),
            StructField("approved_for_ai", BooleanType(), False),
            StructField("contains_restricted_pii", BooleanType(), False),
            StructField("updated_at", StringType(), False),
        ]
    )

    knowledge_rows = [
        (
            "POL-1001", "POLICY", "Roaming charge adjustment policy",
            "A roaming charge may be reviewed and reversed when network records "
            "confirm duplicate or incorrect charging.",
            "BILLING_ADJUSTMENT", "2026-01-01", "POLICY_HDFS",
            "policy/roaming/POL-1001", "INTERNAL", None, None, None,
            True, False, "2026-07-30 09:00:00",
        ),
        (
            "PRD-2001", "PRODUCT", "International Day Pass",
            "The add-on provides eligible international voice, messaging, and "
            "data usage under supported roaming destinations.",
            "ROAMING_PRODUCT", "2026-02-01", "PRODUCT_HDFS",
            "product/roaming/PRD-2001", "PUBLIC", None, None, None,
            True, False, "2026-07-30 09:05:00",
        ),
        (
            "ORD-3001", "ORDER", "Add-on activation status",
            "The roaming add-on was activated successfully and is ready for use.",
            "ORDER_STATUS", "2026-07-01", "ORDER_HDFS",
            "order/ORD-3001", "INTERNAL", "CUST-1001", None, None,
            True, False, "2026-07-30 09:10:00",
        ),
        (
            "USG-4001", "USAGE", "Monthly data usage explanation",
            "Usage summaries aggregate approved network events and can be used "
            "to explain current data consumption and remaining allowance.",
            "DATA_USAGE", "2026-07-01", "USAGE_HDFS",
            "usage/USG-4001", "INTERNAL", "CUST-1001", None, None,
            True, False, "2026-07-30 09:15:00",
        ),
        (
            "PII-9001", "CUSTOMER", "Restricted customer profile",
            "This record must never be indexed.", "CUSTOMER_PROFILE",
            "2026-07-01", "CUSTOMER_HDFS", "customer/PII-9001",
            "RESTRICTED", "CUST-9999", "private@example.com",
            "123 Restricted Street", False, True,
            "2026-07-30 09:20:00",
        ),
    ]

    knowledge_df = (
        spark.createDataFrame(knowledge_rows, knowledge_schema)
        .selectExpr(
            "document_id", "domain", "title", "body", "category",
            "cast(effective_date as date) as effective_date", "source_system",
            "source_reference", "access_level", "customer_id",
            "customer_contact", "billing_address", "approved_for_ai",
            "contains_restricted_pii", "cast(updated_at as timestamp) as updated_at",
        )
    )

    usage_schema = StructType(
        [
            StructField("customer_id", StringType(), False),
            StructField("billing_cycle", StringType(), False),
            StructField("data_used_gb", IntegerType(), False),
            StructField("data_allowance_gb", IntegerType(), False),
            StructField("roaming_events", IntegerType(), False),
            StructField("source_system", StringType(), False),
            StructField("approved_for_ai", BooleanType(), False),
        ]
    )

    usage_rows = [
        ("CUST-1001", "2026-07", 18, 25, 2, "SNOWFLAKE_GOLD", True),
        ("CUST-9999", "2026-07", 24, 25, 8, "SNOWFLAKE_GOLD", False),
    ]

    usage_df = spark.createDataFrame(usage_rows, usage_schema)

    knowledge_df.write.format("delta").mode("overwrite").saveAsTable(knowledge_table)
    usage_df.write.format("delta").mode("overwrite").saveAsTable(usage_table)

    print(f"Created {knowledge_table} with {knowledge_df.count()} rows")
    print(f"Created {usage_table} with {usage_df.count()} rows")


if __name__ == "__main__":
    main()
