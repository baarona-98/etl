# Importation des bibliothèques nécessaires
import os
from datetime import datetime

import pandas as pd

from etl_utils import make_logger, get_engine, upsert_dataframe

# Dossier du projet : tous les fichiers sont lus et écrits ici,
# quel que soit le dossier depuis lequel le script est lancé (terminal ou Airflow)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Les fichiers générés
LOG_FILE = os.path.join(BASE_DIR, "dim_cust_log.txt")
TABLE_NAME = "dim_customers"
RAW_PATH = os.path.join(BASE_DIR, "tmp", "dim_customers_raw.pkl")
TRANSFORMED_PATH = os.path.join(BASE_DIR, "tmp", "dim_customers_transformed.pkl")

# Fichiers intermédiaires : ils servent à passer les données d'une phase à la suivante
# (extract -> transform -> load). Ils sont écrasés à chaque exécution.
TMP_DIR = os.path.join(BASE_DIR, "tmp")

# Ce script permet d'écrire des messages sur le fichier log et d'horodater
log_progress = make_logger(LOG_FILE)


# Fonction d'extraction des données depuis le fichier Excel
def extract():
    df = pd.read_excel(os.path.join(BASE_DIR, "ORDERS.xlsx"), sheet_name="customers")
    log_progress(f"Data successfully extracted : {len(df)} lignes extraites")
    return df


# Fonction de transformation des données extraites
def transform(df):
    # Sélection des données pertinentes et copie du dataframe
    df = df[[
        'customerNumber', 'contactLastName', 'contactFirstName', 'city', 'country',
        'salesRepEmployeeNumber', 'creditLimit'
    ]].copy()
    # Renommage de colonnes
    df.columns = [
        'customer_number', 'contact_last_name', 'contact_first_name', 'city', 'country',
        'sales_rep_employee_number', 'credit_limit'
    ]
    # Conversion de type de colonnes et gestion des valeurs nulles
    df['credit_limit'] = df['credit_limit'].fillna(0).round(2)
    df['sales_rep_employee_number'] = df['sales_rep_employee_number'].fillna(0).astype(int)
    cols_str = ['contact_last_name', 'contact_first_name', 'city', 'country']
    df[cols_str] = df[cols_str].fillna('unknown').astype(str)
    # Jointure de deux dataframes
    engine = get_engine()
    df1 = pd.read_sql_table("dim_employees", engine)
    engine.dispose()
    df = pd.merge(
        df, df1, left_on="sales_rep_employee_number", right_on="employee_number", how="left"
    )
    # Sélection de colonnes
    df = df[[
        'customer_number', 'contact_last_name', 'contact_first_name', 'city', 'country',
        'credit_limit', 'id_dim_emp'
    ]]
    # Conversion et gestion de valeurs nulles
    df['id_dim_emp'] = df['id_dim_emp'].fillna("EMP0000").astype(str)
    # Suppression des lignes en double
    df = df.dropna(how='all').drop_duplicates()
    log_progress(f"Data successfully transformed : {len(df)} lignes transformées")
    return df


# ---------------------------------------------------------------------------
# Les trois phases du pipeline. Chacune est une tâche du DAG Airflow.
# Les données passent d'une phase à l'autre par des fichiers intermédiaires ;
# chaque fonction retourne le chemin du fichier produit (transmis par XCom).
# ---------------------------------------------------------------------------

# Phase 1 : extraction depuis le fichier Excel
def run_extract():
    log_progress("ETL Job Started")
    log_progress("Extract phase Started")
    try:
        data = extract()
        print(data.head())

        # Sauvegarde des données brutes pour la phase suivante
        os.makedirs(TMP_DIR, exist_ok=True)
        data.to_pickle(RAW_PATH)
        log_progress("Data successfully extracted")
    except Exception as e:
        log_progress(f"Extract phase Failed: {e}")
        raise

    log_progress("Extract phase Ended")
    return RAW_PATH


# Phase 2 : transformation des données extraites
def run_transform(raw_path=RAW_PATH):
    log_progress("Transform phase Started")
    try:
        data = pd.read_pickle(raw_path)
        data_transformed = transform(data)
        print(data_transformed.head())

        # Sauvegarde des données transformées pour la phase suivante
        os.makedirs(TMP_DIR, exist_ok=True)
        data_transformed.to_pickle(TRANSFORMED_PATH)
        log_progress("Data successfully transformed")
    except Exception as e:
        log_progress(f"Transform phase Failed: {e}")
        raise

    log_progress("Transform phase Ended")
    return TRANSFORMED_PATH


# Phase 3 : chargement dans PostgreSQL
def run_load(transformed_path=TRANSFORMED_PATH):
    log_progress("Load phase Started")
    try:
        data_transformed = pd.read_pickle(transformed_path)

        # Chargement DB
        log_progress("Load data to db Started")
        engine = get_engine()
        upsert_dataframe(
            data_transformed,
            table_name=TABLE_NAME,
            engine=engine,
            conflict_columns=['customer_number']
        )
        engine.dispose()
        log_progress("Load data to db Ended")

        # Fin du chargement
        log_progress("Load phase Ended")
    except Exception as e:
        log_progress(f"Load phase Failed: {e}")
        raise

    # Fin du processus ETL
    log_progress("ETL Job Ended")


# Pipeline complet : enchaîne les trois phases (utile pour lancer le script seul)
def run_etl():
    raw_path = run_extract()
    transformed_path = run_transform(raw_path)
    run_load(transformed_path)


# Permet toujours de lancer le script seul : python dim_customers.py
if __name__ == "__main__":
    run_etl()