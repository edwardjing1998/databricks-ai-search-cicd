import argparse
import sys
from pathlib import Path

# A normal Python process defines __file__. Databricks serverless executes a
# spark_python_task through an IPython wrapper that exposes the script path as
# "filename". Support both execution models before importing src.*.
executed_file = globals().get("__file__") or globals().get("filename")

if executed_file:
    project_root = Path(executed_file).resolve().parents[2]
    project_root_text = str(project_root)

    if project_root_text not in sys.path:
        sys.path.insert(0, project_root_text)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.common.ai_document_transformations import build_ai_documents


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build an AI-ready Delta table")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--source-schema", required=True)
    parser.add_argument("--ai-schema", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = SparkSession.builder.getOrCreate()

    source_schema = f"{args.catalog}.{args.source_schema}"
    ai_schema = f"{args.catalog}.{args.ai_schema}"
    knowledge_table = f"{source_schema}.knowledge_content"
    usage_table = f"{source_schema}.customer_usage_summary"
    target_table = f"{ai_schema}.ai_knowledge_documents"

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ai_schema}")

    knowledge_df = spark.table(knowledge_table)
    usage_df = spark.table(usage_table)

    # This transformation is shared with the local PySpark unit tests.
    ai_documents_df = build_ai_documents(
        knowledge_df=knowledge_df,
        usage_df=usage_df,
        token_salt="att-demo-salt",
    )

    (
        ai_documents_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    # A standard Delta Sync index requires Change Data Feed on its source table.
    spark.sql(
        f"ALTER TABLE {target_table} "
        "SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )

    restricted_count = knowledge_df.filter(
        ~F.col("approved_for_ai") | F.col("contains_restricted_pii")
    ).count()
    indexed_count = ai_documents_df.count()

    assert "customer_contact" not in ai_documents_df.columns
    assert "billing_address" not in ai_documents_df.columns
    assert indexed_count > 0

    print(f"Wrote {indexed_count} approved documents to {target_table}")
    print(f"Excluded {restricted_count} restricted or unapproved records")


if __name__ == "__main__":
    main()
