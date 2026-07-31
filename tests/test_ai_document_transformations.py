from datetime import date, datetime

from src.common.ai_document_transformations import build_ai_documents


def test_build_ai_documents_filters_pii_and_keeps_latest_record(spark) -> None:
    knowledge_df = spark.createDataFrame(
        [
            (
                "DOC-100", "POLICY", "Old roaming policy", "Old text",
                "ROAMING", date(2026, 1, 1), "HDFS", "policy/DOC-100",
                "INTERNAL", "CUST-100", None, None, True, False,
                datetime(2026, 7, 1, 9, 0),
            ),
            (
                "DOC-100", "POLICY", "Current roaming policy",
                "Incorrect roaming charges can be reviewed.", "ROAMING",
                date(2026, 2, 1), "HDFS", "policy/DOC-100", "INTERNAL",
                "CUST-100", None, None, True, False,
                datetime(2026, 7, 2, 9, 0),
            ),
            (
                "PII-900", "CUSTOMER", "Private profile",
                "Must never be indexed", "CUSTOMER", date(2026, 1, 1),
                "HDFS", "customer/PII-900", "RESTRICTED", "CUST-900",
                "private@example.com", "100 Private Street", False, True,
                datetime(2026, 7, 3, 9, 0),
            ),
        ],
        """
        document_id string, domain string, title string, body string,
        category string, effective_date date, source_system string,
        source_reference string, access_level string, customer_id string,
        customer_contact string, billing_address string,
        approved_for_ai boolean, contains_restricted_pii boolean,
        updated_at timestamp
        """,
    )

    usage_df = spark.createDataFrame(
        [
            ("CUST-100", "2026-07", 18, 25, 2, "SNOWFLAKE_GOLD", True),
            ("CUST-900", "2026-07", 24, 25, 8, "SNOWFLAKE_GOLD", False),
        ],
        """
        customer_id string, billing_cycle string, data_used_gb integer,
        data_allowance_gb integer, roaming_events integer,
        source_system string, approved_for_ai boolean
        """,
    )

    result = build_ai_documents(knowledge_df, usage_df, "unit-test-salt")
    rows = result.collect()

    assert len(rows) == 1
    assert rows[0]["document_id"] == "DOC-100"
    assert rows[0]["title"] == "Current roaming policy"
    assert "used 18 GB of 25 GB" in rows[0]["searchable_text"]
    assert rows[0]["customer_token"] != "CUST-100"
    assert len(rows[0]["customer_token"]) == 64
    assert "customer_contact" not in result.columns
    assert "billing_address" not in result.columns
