from datetime import datetime, timedelta

from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.python import PythonOperator

# Chemin du projet DANS le conteneur (volume ./Macrobus_ETL:/opt/airflow/Macrobus_ETL du docker-compose)
PROJECT_DIR = "/opt/airflow/Macrobus_ETL"

# Asset produit par le DAG de dimension dim_productlines
productlines_asset = Asset("dim_productlines_ready")

# Déclarer l'Asset produit par ce DAG
products_asset = Asset("dim_products_ready")


def _dim_products():
    # L'import se fait dans une fonction, et non en haut du fichier :
    # ainsi l'analyse du DAG par Airflow reste rapide (pas de pandas chargé à chaque analyse).
    import sys

    if PROJECT_DIR not in sys.path:
        sys.path.insert(0, PROJECT_DIR)

    import dim_products

    return dim_products


def extract():
    # Retourne le chemin du fichier de données brutes (transmis à la tâche suivante par XCom)
    return _dim_products().run_extract()


def transform(raw_path):
    # Retourne le chemin du fichier de données transformées
    return _dim_products().run_transform(raw_path)


def load(transformed_path):
    _dim_products().run_load(transformed_path)


with DAG(
    dag_id="dim_products_pipeline",
    description="ETL dim_products : extract (Excel) -> transform -> load (PostgreSQL)",
    start_date=datetime(2026, 12, 20),
    schedule=[productlines_asset],
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=10),
    },
    tags=["etl", "dim_products"],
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
        outlets=[products_asset],
    )

    extract_task >> transform_task >> load_task
