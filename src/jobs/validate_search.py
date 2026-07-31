import argparse
import json

from databricks.ai_search.client import AISearchClient


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate AI Search retrieval")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--ai-schema", required=True)
    parser.add_argument("--endpoint-name", required=True)
    parser.add_argument(
        "--question",
        default="Can an incorrect roaming charge be reversed?",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    index_name = f"{args.catalog}.{args.ai_schema}.ai_knowledge_index"
    client = AISearchClient()
    index = client.get_index(
        endpoint_name=args.endpoint_name,
        index_name=index_name,
    )

    results = index.similarity_search(
        query_text=args.question,
        columns=[
            "document_id",
            "searchable_text",
            "title",
            "domain",
            "category",
            "source_reference",
            "access_level",
        ],
        filters={"access_level NOT": ("RESTRICTED",)},
        num_results=3,
        query_type="HYBRID",
    )

    data_array = results.get("result", {}).get("data_array", [])
    if not data_array:
        raise RuntimeError(f"AI Search returned no results: {results}")

    serialized = json.dumps(results, indent=2, default=str)
    forbidden_values = ["private@example.com", "123 Restricted Street", "CUST-9999"]
    for forbidden in forbidden_values:
        if forbidden in serialized:
            raise RuntimeError(f"Restricted value leaked into search results: {forbidden}")

    print(f"Question: {args.question}")
    print(f"Returned {len(data_array)} governed search results")
    print(serialized)


if __name__ == "__main__":
    main()
