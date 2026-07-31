import pytest

from src.common.governance import tokenize_identifier, validate_ai_columns


def test_token_is_deterministic_and_hides_identifier() -> None:
    first = tokenize_identifier("CUST-1001", "unit-test-salt")
    second = tokenize_identifier("CUST-1001", "unit-test-salt")

    assert first == second
    assert "CUST-1001" not in first
    assert len(first) == 64


def test_safe_ai_schema_is_accepted() -> None:
    validate_ai_columns(["document_id", "searchable_text", "access_level"])


def test_restricted_ai_schema_is_rejected() -> None:
    with pytest.raises(ValueError, match="Restricted fields"):
        validate_ai_columns(["document_id", "customer_contact"])

