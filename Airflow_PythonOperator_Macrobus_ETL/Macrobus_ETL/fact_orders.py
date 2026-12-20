# Importation des bibliothèques nécessaires
import os

import pandas as pd

from etl_utils import make_logger, get_engine, upsert_dataframe

# Dossier du projet : tous les fichiers sont lus et écrits ici,
# quel que soit le dossier depuis lequel le script est lancé (terminal ou Airflow)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Les fichiers générés
LOG_FILE = os.path.join(BASE_DIR, "fact_orders_log.txt")
TABLE_NAME = "fact_orders"
RAW_PATH = os.path.join(BASE_DIR, "tmp", "fact_orders_raw.pkl")
TRANSFORMED_PATH = os.path.join(BASE_DIR, "tmp", "fact_orders_transformed.pkl")

# Fichiers intermédiaires : ils servent à passer les données d'une phase à la suivante
# (extract -> transform -> load). Ils sont écrasés à chaque exécution.
TMP_DIR = os.path.join(BASE_DIR, "tmp")

# Ce script permet d'écrire des messages sur le fichier log et d'horodater
log_progress = make_logger(LOG_FILE)


# Fonction d'extraction des données depuis le fichier Excel
def extract():
    df = pd.merge(
        pd.read_excel(os.path.join(BASE_DIR, "ORDERS.xlsx"), sheet_name="orders"),
        pd.read_excel(os.path.join(BASE_DIR, "ORDERS.xlsx"), sheet_name="orderdetails"),
        on="orderNumber",
        how="left"
    )
    log_progress(f"Data successfully extracted : {len(df)} lignes extraites")
    return df


# Fonction de transformation des données extraites
def transform(df):
    # Sélection des données pertinentes et copie du dataframe
    df = df[[
        'orderNumber', 'orderDate', 'requiredDate', 'shippedDate', 'status', 'customerNumber',
        'productCode', 'quantityOrdered', 'priceEach', 'orderLineNumber'
    ]].copy()
    # Renommage de colonnes
    df.columns = [
        'order_number', 'order_date', 'required_date', 'shipped_date', 'status', 'customer_number',
        'product_code', 'quantity_ordered', 'price_each', 'order_line_number'
    ]
    # Conversion de type de colonnes et gestion des valeurs nulles
    cols_itg = ['order_number', 'customer_number', 'quantity_ordered', 'order_line_number']
    df[cols_itg] = df[cols_itg].fillna(0).astype(int)
    df['price_each'] = df['price_each'].fillna(0).round(2)
    columns_str = ['status', 'product_code']
    df[columns_str] = df[columns_str].fillna('unknown').astype(str)
    df['order_date'] = pd.to_datetime(df['order_date'], errors='coerce')
    df['required_date'] = pd.to_datetime(df['required_date'], errors='coerce')
    df['shipped_date'] = pd.to_datetime(df['shipped_date'], errors='coerce')

    # Jointure avec les dimensions
    engine = get_engine()
    dim_products = pd.read_sql_table("dim_products", engine)
    dim_customers = pd.read_sql_table("dim_customers", engine)
    dim_date = pd.read_sql_table("dim_date", engine)
    engine.dispose()

    df_enriched = pd.merge(df, dim_products, on='product_code', how='left')
    dim_date['date'] = pd.to_datetime(dim_date['date']).dt.normalize()
    for col in ['order_date', 'required_date', 'shipped_date']:
        df_enriched[col] = pd.to_datetime(df_enriched[col], errors='coerce').dt.normalize()
    date_map = dim_date.set_index('date')['id_dim_time'].to_dict()
    df_enriched['id_dim_time_order'] = df_enriched['order_date'].map(date_map)
    df_enriched['id_dim_time_required'] = df_enriched['required_date'].map(date_map)
    df_enriched['id_dim_time_shipped'] = df_enriched['shipped_date'].map(date_map)
    for col in ['id_dim_time_order', 'id_dim_time_required', 'id_dim_time_shipped']:
        n_unmapped = df_enriched[col].isna().sum()
        log_progress(f"{col}: {n_unmapped} dates non mappées")
        df_enriched[col] = df_enriched[col].fillna(9999).astype(int)
    df_merged = pd.merge(df_enriched, dim_customers, on='customer_number', how='left')
    df_final = df_merged[[
        'id_dim_cust', 'id_dim_prod', 'id_dim_time_order', 'id_dim_time_required',
        'id_dim_time_shipped', 'order_number', 'status', 'quantity_ordered', 'price_each', 'order_line_number'
    ]]
    df_final = df_final[(df_final['quantity_ordered'] > 0) & (df_final['price_each'] > 0)]
    df_final['id_dim_cust'] = df_final['id_dim_cust'].fillna('CUST0000')
    df_final['id_dim_prod'] = df_final['id_dim_prod'].fillna(0).astype(int)
    log_progress(f"Data successfully transformed : {len(df_final)} lignes transformées")
    return df_final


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
            conflict_columns=['order_number', 'order_line_number']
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


# Permet toujours de lancer le script seul : python fact_orders.py
if __name__ == "__main__":
    run_etl()