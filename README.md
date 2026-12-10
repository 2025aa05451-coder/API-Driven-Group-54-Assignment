# AIMLCZG549 - Titanic data pipeline

The project analyses the public Seaborn Titanic dataset and prepares a
Prefect Cloud deployment for ingestion, preprocessing, exploratory analysis,
logging and API access.

## Prefect Cloud setup

See [Prefect setup and API testing](prefect_cloud/README.md) for the complete
steps on the deployment system. The prepared flow runs the existing full
analysis and is configured for a two-minute schedule. Prefect Cloud provides
orchestration and monitoring; the `serve` process executes the flow on the
machine where it is started. Cloud deployment and cloud API evidence are
pending until actually performed.

## Main files

- [Prefect flow](prefect_cloud/titanic_flow.py) and
  [dependencies](prefect_cloud/requirements.txt)
- [Prefect Cloud API test](prefect_cloud/api_test.py)
- [Standalone Titanic analysis](scripts/data_pipeline.py) and
  [input dataset](data/titanic.csv)
- [Final report notebook](notebooks/Titanic_Final_Report.ipynb)
- [Published dashboard](https://2025aa05599-wilp-bits-pilani.github.io/AS1-APIDriven-AIMLCZG549/dashboard/):
  a GitHub Pages snapshot, not an automatically updated Prefect dashboard

The Airflow DAG, API client, older Word and Markdown reports, and GCP guide are
retained as historical material. They are not the Prefect deployment or proof
that it has run. The old Airflow API client can use mock responses; use the
Prefect API test for new Prefect evidence.
