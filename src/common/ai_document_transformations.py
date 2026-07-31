from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def build_usage_facts(usage_df: DataFrame) -> DataFrame:
    """Return only AI-approved usage facts, formatted for retrieval."""
    return (
        usage_df
        .filter(F.col("approved_for_ai"))
        .select(
            "customer_id",
            F.concat_ws(
                " ",
                F.lit("Billing cycle"),
                F.col("billing_cycle"),
                F.lit("used"),
                F.col("data_used_gb").cast("string"),
                F.lit("GB of"),
                F.col("data_allowance_gb").cast("string"),
                F.lit("GB and recorded"),
                F.col("roaming_events").cast("string"),
                F.lit("roaming events."),
            ).alias("structured_facts"),
        )
    )


def build_ai_documents(
    knowledge_df: DataFrame,
    usage_df: DataFrame,
    token_salt: str,
) -> DataFrame:
    """Build the governed, deduplicated document DataFrame used by AI Search."""
    approved_documents = knowledge_df.filter(
        F.col("approved_for_ai")
        & ~F.col("contains_restricted_pii")
        & F.col("access_level").isin("PUBLIC", "INTERNAL")
    )

    enriched = approved_documents.join(
        build_usage_facts(usage_df),
        on="customer_id",
        how="left",
    )

    safe_documents = (
        enriched
        .withColumn(
            "customer_token",
            F.when(
                F.col("customer_id").isNotNull(),
                F.sha2(
                    F.concat(F.lit(f"{token_salt}:"), F.col("customer_id")),
                    256,
                ),
            ),
        )
        .withColumn(
            "searchable_text",
            F.concat_ws(
                "\n",
                F.concat(F.lit("Title: "), F.col("title")),
                F.concat(F.lit("Domain: "), F.col("domain")),
                F.concat(F.lit("Category: "), F.col("category")),
                F.concat(F.lit("Content: "), F.col("body")),
                F.when(
                    F.col("structured_facts").isNotNull(),
                    F.concat(
                        F.lit("Approved analytical facts: "),
                        F.col("structured_facts"),
                    ),
                ),
            ),
        )
    )

    latest = Window.partitionBy("document_id").orderBy(
        F.col("updated_at").desc()
    )

    return (
        safe_documents
        .withColumn("row_number", F.row_number().over(latest))
        .filter(F.col("row_number") == 1)
        .select(
            "document_id",
            "searchable_text",
            "title",
            "domain",
            "category",
            "effective_date",
            "source_system",
            "source_reference",
            "access_level",
            "customer_token",
            "updated_at",
            F.current_timestamp().alias("ai_processed_at"),
        )
    )
