import hashlib
from typing import Iterable


FORBIDDEN_AI_FIELDS = frozenset(
    {
        "customer_contact",
        "billing_address",
        "social_security_number",
        "payment_card_number",
    }
)


def tokenize_identifier(identifier: str, salt: str) -> str:
    """Return a deterministic SHA-256 token for a business identifier."""
    value = f"{salt}:{identifier}".encode("utf-8")
    return hashlib.sha256(value).hexdigest()


def validate_ai_columns(columns: Iterable[str]) -> None:
    """Reject schemas that expose explicitly forbidden fields."""
    detected = FORBIDDEN_AI_FIELDS.intersection(set(columns))
    if detected:
        raise ValueError(f"Restricted fields cannot enter the AI table: {sorted(detected)}")

