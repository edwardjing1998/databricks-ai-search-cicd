# Databricks AI Search: Local PySpark + GitHub CI/CD

This project deliberately uses two execution environments while sharing one
source tree:

1. **Local PySpark environment** — PyCharm/Mac unit tests for filtering,
   deduplication, joins, tokenization, and document construction.
2. **Databricks environment** — serverless Spark jobs for Delta tables, Unity
   Catalog, AI Search endpoint/index creation, synchronization, and retrieval.

`src/common/ai_document_transformations.py` contains the shared DataFrame
business logic. The Databricks job calls it, and the local tests exercise the
same function.

## Project structure

```text
databricks-ai-search-cicd/
├── .github/workflows/deploy-databricks.yml
├── databricks.yml
├── requirements-dev.txt
├── requirements-local.txt
├── src/
│   ├── common/
│   │   ├── ai_document_transformations.py
│   │   └── governance.py
│   └── jobs/
│       ├── seed_learning_data.py
│       ├── prepare_ai_documents.py
│       ├── provision_and_sync_index.py
│       └── validate_search.py
└── tests/
    ├── conftest.py
    ├── test_ai_document_transformations.py
    └── test_governance.py
```

## Data flow in Databricks

1. Create sample governed knowledge and usage Delta tables.
2. Exclude restricted/unapproved records and PII fields.
3. Deduplicate documents, tokenize customer IDs, and join approved usage facts.
4. Write an AI-ready Delta table and enable Change Data Feed.
5. Create/reuse an AI Search endpoint and triggered Delta Sync index.
6. Synchronize the index and run a filtered hybrid-search validation.

Default objects:

```text
workspace.staging_silver.knowledge_content
workspace.staging_silver.customer_usage_summary
workspace.staging_ai.ai_knowledge_documents
workspace.staging_ai.ai_knowledge_index
AI Search endpoint: att-learning-ai-search
```

## A. Configure the local PySpark environment

### A1. Requirements

- Python 3.12
- Java 17
- PyCharm (optional)

Check Java:

```bash
java -version
/usr/libexec/java_home -V
```

If Java 17 is installed, configure the current terminal:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
export PATH="$JAVA_HOME/bin:$PATH"
```

### A2. Create the virtual environment

Run from the project root:

```bash
/Library/Frameworks/Python.framework/Versions/3.12/bin/python3 -m venv .venv-pyspark
source .venv-pyspark/bin/activate
python -m pip install --upgrade pip
python -m pip install --requirement requirements-local.txt
```

Do not install `databricks-connect` in this environment. It conflicts with
open-source `pyspark`.

Verify:

```bash
which python
python --version
java -version
python -c "import pyspark; print(pyspark.__version__)"
```

### A3. Run local tests

```bash
python -m pytest tests -v
```

The PySpark fixture uses `local[2]`, so Spark runs locally with two worker
threads. No Databricks connection is used by these tests.

### A4. Configure PyCharm

1. Open **Settings > Project > Python Interpreter**.
2. Choose **Add Interpreter > Local Interpreter > Existing**.
3. Select `<project>/.venv-pyspark/bin/python`.
4. Create a pytest run configuration with target `tests` and the project root
   as its working directory.
5. If PyCharm cannot start Spark, add `JAVA_HOME` to the run configuration,
   using the value returned by `/usr/libexec/java_home -v 17`.

## B. Configure GitHub and Databricks staging

### B1. Databricks prerequisites

In the Databricks Free Edition workspace, confirm:

- The workspace URL, such as
  `https://dbc-xxxxxxxx-xxxx.cloud.databricks.com`.
- The `workspace` catalog is available.
- Serverless jobs and AI Search are available.
- A personal access token is available for this learning project.

Free Edition permits only one AI Search endpoint. If you already created one,
change `endpoint_name` in `databricks.yml` to its existing name.

### B2. Create GitHub staging configuration

In the GitHub repository, open:

```text
Settings > Environments > New environment
```

Create an environment named exactly:

```text
staging
```

Under **Environment variables**, create:

```text
Name:  DATABRICKS_HOST
Value: https://dbc-xxxxxxxx-xxxx.cloud.databricks.com
```

Under **Environment secrets**, create:

```text
Name:  DATABRICKS_TOKEN
Value: <your Databricks personal access token>
```

Do not include quotes, and do not commit the token to Git.

## C. Push the project to GitHub

If this directory is not already a Git repository:

```bash
git init
git branch -M main
git add .
git commit -m "Add local PySpark tests and Databricks deployment pipeline"
git remote add origin https://github.com/<github-user>/<repository>.git
git push -u origin main
```

GitHub no longer accepts account passwords for HTTPS Git operations. Authenticate
with GitHub CLI or a GitHub personal access token:

```bash
gh auth login
gh auth setup-git
git push -u origin main
```

For later updates:

```bash
git add .
git commit -m "Update AI Search pipeline"
git push origin main
```

## D. What GitHub Actions performs

Every push to `main` that changes project files runs:

1. Checkout source.
2. Install Python 3.12 and Java 17.
3. Install local PySpark test dependencies.
4. Run local unit tests on the GitHub runner.
5. Validate the YAML files.
6. Install the Databricks CLI.
7. Authenticate with `DATABRICKS_HOST` and `DATABRICKS_TOKEN`.
8. Validate and deploy the Databricks Asset Bundle.
9. Start the deployed `ai_search_pipeline` and wait for its result.

Monitor it at:

```text
GitHub repository > Actions > Deploy Databricks AI Search Pipeline
```

## E. Verify the deployment in Databricks

Open the Databricks workspace and navigate to:

```text
Workflows > Jobs & Pipelines > att-ai-search-staging-pipeline
```

Open the latest run and verify all four tasks are green:

```text
seed_learning_data
prepare_ai_documents
provision_and_sync_index
validate_search
```

Use the SQL editor to inspect the generated table:

```sql
SELECT
    document_id,
    title,
    domain,
    access_level,
    customer_token,
    searchable_text
FROM workspace.staging_ai.ai_knowledge_documents;
```

Then inspect the index under **Catalog > workspace > staging_ai** or the AI
Search/Vector Search page available in your workspace.

## F. Optional local bundle deployment

GitHub Actions is the normal deployment path. For troubleshooting, you can also
deploy from the Mac after installing the Databricks CLI:

```bash
databricks auth login \
  --host https://dbc-xxxxxxxx-xxxx.cloud.databricks.com \
  --profile free-edition

databricks bundle validate -t staging --profile free-edition
databricks bundle deploy -t staging --profile free-edition
databricks bundle run -t staging ai_search_pipeline --profile free-edition
```

## Environment boundaries

Local PySpark tests cover portable DataFrame logic. Databricks execution covers
Delta storage, Unity Catalog, Change Data Feed, managed embeddings, AI Search,
permissions, and the complete workflow. Open-source PySpark cannot faithfully
emulate those Databricks-managed services.

## Production changes

- Remove the sample-data task and use governed source tables.
- Store the tokenization salt in a managed secret rather than source code.
- Replace PAT authentication with workload identity federation/service principal.
- Use separate development, staging, and production targets/catalogs.
- Add deployment approvals and integration tests before production promotion.
