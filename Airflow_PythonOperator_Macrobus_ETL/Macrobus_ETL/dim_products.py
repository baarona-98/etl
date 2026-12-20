# Importation des bibliothèques nécessaires
import os
from datetime import datetime

import pandas as pd

from etl_utils import make_logger, get_engine, upsert_dataframe

# Dossier du projet : tous les fichiers sont lus et écrits ici,
# quel que soit le dossier depuis lequel le script est lancé (terminal ou Airflow)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Les fichiers générés
LOG_FILE = os.path.join(BASE_DIR, "dim_prod_log.txt")
TABLE_NAME = "dim_products"
RAW_PATH = os.path.join(BASE_DIR, "tmp", "dim_products_raw.pkl")
TRANSFORMED_PATH = os.path.join(BASE_DIR, "tmp", "dim_products_transformed.pkl")

# Fichiers intermédiaires : ils servent à passer les données d'une phase à la suivante
# (extract -> transform -> load). Ils sont écrasés à chaque exécution.
TMP_DIR = os.path.join(BASE_DIR, "tmp")

# Ce script permet d'écrire des messages sur le fichier log et d'horodater
log_progress = make_logger(LOG_FILE)


# Fonction d'extraction des données depuis le fichier Excel
def extract():
    df = pd.read_excel(os.path.join(BASE_DIR, "ORDERS.xlsx"), sheet_name="products")
    log_progress(f"Data successfully extracted : {len(df)} lignes extraites")
    return df


# Fonction de transformation des données extraites
def transform(df):
    # Sélection des données pertinentes et copie du dataframe
    df = df[[
        'productCode', 'productName', 'productLine', 'productDescription', 'quantityInStock',
        'buyPrice', 'MSRP'
    ]].copy()
    # Renommage de colonnes
    df.columns = [
        'product_code', 'product_name', 'product_line', 'product_description', 'quantity_in_stock',
        'buy_price', 'msrp'
    ]
    # Conversion de type de colonnes et gestion des valeurs nulles
    cols_str = ['product_code', 'product_name', 'product_line', 'product_description']
    df[cols_str] = df[cols_str].fillna('unknown').astype(str)
    cols_flt = ['buy_price', 'msrp']
    df[cols_flt] = df[cols_flt].fillna(0).round(2)
    df['quantity_in_stock'] = df['quantity_in_stock'].fillna(0).astype(int)
    # Jointure de deux dataframes
    engine = get_engine()
    df1 = pd.read_sql_table("dim_productlines", engine)
    engine.dispose()
    df = pd.merge(df, df1, on="product_line", how="left")
    # Sélection de colonnes
    df = df[[
        'product_code', 'product_name', 'product_description', 'quantity_in_stock',
        'buy_price', 'msrp', 'id_dim_prodline'
    ]]
    # Conversion de colonne et gestion de valeurs nulles
    df['id_dim_prodline'] = df['id_dim_prodline'].fillna(0).astype(int)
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
            conflict_columns=['product_code']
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


# Permet toujours de lancer le script seul : python dim_products.py
if __name__ == "__main__":
    run_etl()