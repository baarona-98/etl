from datetime import datetime, timedelta

from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.bash import BashOperator

SCRIPTS_DIR = "/opt/airflow/Retail_Sales_ETL"

# Déclarer les Assets produits par les DAGs de dimensions
customers_asset = Asset("dim_customers_ready")
products_asset = Asset("dim_products_ready")
regions_asset = Asset("dim_regions_ready")

with DAG(
    dag_id="fact_sales_pipeline",
    description="ETL fact_sales : python fact_sales.py",
    start_date=datetime(2026, 12, 20),
    schedule=[customers_asset, products_asset, regions_asset],
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=15),
    },
    tags=["etl", "fact_sales", "bash"],
):
    # Tâche 1 : extraction (fichier source + 4 dimensions depuis PostgreSQL)
    t_extract = BashOperator(
        task_id="extract",
        bash_command=f"cd {SCRIPTS_DIR} && python -c 'from fact_sales import run_extract; run_extract()'",
    )

    # Tâche 2 : transformation (jointures avec les dimensions)
    t_transform = BashOperator(
        task_id="transform",
        bash_command=f"cd {SCRIPTS_DIR} && python -c 'from fact_sales import run_transform; run_transform()'",
    )

    # Tâche 3 : chargement dans PostgreSQL (pas d'outlets ici)
    t_load = BashOperator(
        task_id="load",
        bash_command=f"cd {SCRIPTS_DIR} && python -c 'from fact_sales import run_load; run_load()'",
    )

    # Ordre d'exécution
    t_extract >> t_transform >> t_load
