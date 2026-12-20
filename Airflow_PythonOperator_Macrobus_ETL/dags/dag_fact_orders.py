from datetime import datetime, timedelta

from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.python import PythonOperator

# Chemin du projet DANS le conteneur (volume ./Macrobus_ETL:/opt/airflow/Macrobus_ETL du docker-compose)
PROJECT_DIR = "/opt/airflow/Macrobus_ETL"

# Les 2 Assets produits par les DAGS de dimensions dim_customers et dim_products
customers_asset      = Asset("dim_customers_ready")
products_asset       = Asset("dim_products_ready")


def _fact_orders():
    # L'import se fait dans une fonction, et non en haut du fichier :
    # ainsi l'analyse du DAG par Airflow reste rapide (pas de pandas chargé à chaque analyse).
    import sys

    if PROJECT_DIR not in sys.path:
        sys.path.insert(0, PROJECT_DIR)

    import fact_orders

    return fact_orders


def extract():
    # Retourne le chemin du fichier de données brutes (transmis à la tâche suivante par XCom)
    return _fact_orders().run_extract()


def transform(raw_path):
    # Retourne le chemin du fichier de données transformées
    return _fact_orders().run_transform(raw_path)


def load(transformed_path):
    _fact_orders().run_load(transformed_path)


with DAG(
    dag_id="fact_orders_pipeline",
    description="ETL fact_orders : extract (Excel) -> transform -> load (PostgreSQL)",
    start_date=datetime(2026, 12, 20),
    schedule=[customers_asset, products_asset],
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=10),
    },
    tags=["etl", "fact_orders"],
):
    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
        op_kwargs={"raw_path": extract_task.output},
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
        op_kwargs={"transformed_path": transform_task.output},
    )

    extract_task >> transform_task >> load_task
