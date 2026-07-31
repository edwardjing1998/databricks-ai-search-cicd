import argparse
import time
from typing import Any

from databricks.ai_search.client import AISearchClient


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Create and sync an AI Search index")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--ai-schema", required=True)
    parser.add_argument("--endpoint-name", required=True)
    parser.add_argument("--embedding-model-endpoint", required=True)
    parser.add_argument("--timeout-seconds", type=int, default=1800)
    return parser.parse_args()


def nested_value(value: Any, *keys: str, default: str = "") -> str:
    current = value
    for key in keys:
        if not isinstance(current, dict):
            return default
        current = current.get(key)
    return str(current or default)


def wait_for_endpoint(
    client: AISearchClient,
    endpoint_name: str,
    timeout_seconds: int,
) -> None:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        details = client.get_endpoint(name=endpoint_name)
        state = (
            nested_value(details, "endpoint_status", "state")
            or nested_value(details, "status", "state")
            or nested_value(details, "state")
        ).upper()
        print(f"Endpoint {endpoint_name} state: {state or details}")
        if state in {"ONLINE", "READY"}:
            return
        if state in {"FAILED", "DELETED"}:
            raise RuntimeError(f"Endpoint entered terminal state {state}: {details}")
        time.sleep(15)
    raise TimeoutError(f"Endpoint {endpoint_name} did not become ready")


def wait_for_index(index: Any, timeout_seconds: int) -> None:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        details = index.describe()
        state = nested_value(details, "status", "detailed_state").upper()
        print(f"Index state: {state or details}")
        if state.startswith("ONLINE"):
            return
        if "FAIL" in state:
            raise RuntimeError(f"Index entered terminal state {state}: {details}")
        time.sleep(15)
    raise TimeoutError("AI Search index did not become ONLINE")


def main() -> None:
    args = parse_args()
    source_table = f"{args.catalog}.{args.ai_schema}.ai_knowledge_documents"
    index_name = f"{args.catalog}.{args.ai_schema}.ai_knowledge_index"
    client = AISearchClient()

    try:
        client.get_endpoint(name=args.endpoint_name)
        print(f"Using existing endpoint {args.endpoint_name}")
    except Exception as error:
        print(f"Endpoint lookup returned {type(error).__name__}; creating endpoint")
        client.create_endpoint(name=args.endpoint_name, endpoint_type="STANDARD")

    wait_for_endpoint(client, args.endpoint_name, args.timeout_seconds)

    index_created = False
    try:
        index = client.get_index(
            endpoint_name=args.endpoint_name,
            index_name=index_name,
        )
        print(f"Using existing index {index_name}")
    except Exception as error:
        print(f"Index lookup returned {type(error).__name__}; creating index")
        index = client.create_delta_sync_index(
            endpoint_name=args.endpoint_name,
            source_table_name=source_table,
            index_name=index_name,
            pipeline_type="TRIGGERED",
            primary_key="document_id",
            embedding_source_column="searchable_text",
            embedding_model_endpoint_name=args.embedding_model_endpoint,
            columns_to_sync=[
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
                "ai_processed_at",
            ],
        )
        index_created = True

    if not index_created:
        print(f"Triggering incremental synchronization for {index_name}")
        index.sync()
        time.sleep(10)

    wait_for_index(index, args.timeout_seconds)
    print(f"AI Search index is ready: {index_name}")


if __name__ == "__main__":
    main()

