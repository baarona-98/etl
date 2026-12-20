from datetime import datetime, timedelta

from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.bash import BashOperator

SCRIPTS_DIR = "/opt/airflow/Retail_Sales_ETL"

# Déclarer l'Asset produit par ce DAG
products_asset = Asset("dim_products_ready")

with DAG(
    dag_id="dim_products_pipeline",
    description="ETL dim_products : python dim_products.py",
    start_date=datetime(2026, 12, 20),
    schedule="0 21 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=10),
    },
    tags=["etl", "dim_products", "bash"],
):
    # Tâche 1 : extraction
    t_extract = BashOperator(
        task_id="extract",
        bash_command=f"cd {SCRIPTS_DIR} && python -c 'from dim_products import run_extract; run_extract()'",
    )

    # Tâche 2 : transformation
    t_transform = BashOperator(
        task_id="transform",
        bash_command=f"cd {SCRIPTS_DIR} && python -c 'from dim_products import run_transform; run_transform()'",
    )

    # Tâche 3 : chargement
    t_load = BashOperator(
        task_id="load",
        bash_command=f"cd {SCRIPTS_DIR} && python -c 'from dim_products import run_load; run_load()'",
        outlets=[products_asset],
    )

    # Ordre d'exécution
    t_extract >> t_transform >> t_load
