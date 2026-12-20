# Importation des bibliothèques nécessaires
import os

import pandas as pd

from etl_utils import make_logger, get_engine, upsert_dataframe

# Dossier du projet : tous les fichiers sont lus et écrits ici,
# quel que soit le dossier depuis lequel le script est lancé (terminal ou Airflow)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Les fichiers générés
LOG_FILE = os.path.join(BASE_DIR, "fact_sales_log.txt")
TABLE_NAME = "fact_sales"
CSV_FILE = os.path.join(BASE_DIR, "retail_sales_dataset.csv")
RAW_PATH = os.path.join(BASE_DIR, "tmp", "fact_sales_raw.pkl")
TRANSFORMED_PATH = os.path.join(BASE_DIR, "tmp", "fact_sales_transformed.pkl")

# Fichiers intermédiaires : ils servent à passer les données d'une phase à la suivante
# (extract -> transform -> load). Ils sont écrasés à chaque exécution.
TMP_DIR = os.path.join(BASE_DIR, "tmp")

# Ce script permet d'écrire des messages sur le fichier log et d'horodater
log_progress = make_logger(LOG_FILE)


# Fonction d'extraction des données depuis le fichier CSV et des tables de dimensions
def extract():
    # Extraction du fichier source
    df = pd.read_csv(CSV_FILE)
    log_progress(f"Data successfully extracted : {len(df)} lignes extraites du fichier source")

    # Extraction des dimensions depuis PostgreSQL
    engine = get_engine()
    dim_customers = pd.read_sql_table("dim_customers", engine)
    dim_products = pd.read_sql_table("dim_products", engine)
    dim_regions = pd.read_sql_table("dim_regions", engine)
    dim_date = pd.read_sql_table("dim_date", engine)
    engine.dispose()

    log_progress("Dimensions extraites depuis PostgreSQL")
    return df, dim_customers, dim_products, dim_regions, dim_date


# Fonction de transformation des données extraites
def transform(data, dim_customers, dim_products, dim_regions, dim_date):
    df = data.copy()
    # Suppression de lignes ayant une valeur nulle pour transaction_id
    df = df.dropna(subset=["transaction_id"])
    # Conversion des colonnes
    df["transaction_id"] = df["transaction_id"].astype(str)
    cols_itg = ["quantity", "discount_pct"]
    df[cols_itg] = df[cols_itg].fillna(0).astype(int)
    cols_str = ["payment_method", "sales_channel"]
    df[cols_str] = df[cols_str].fillna("unknown").astype(str)
    df["unit_price"] = df["unit_price"].fillna(0).astype(float)
    df["transaction_date"] = pd.to_datetime(df["transaction_date"], errors='coerce').dt.normalize()
    dim_date["date"] = pd.to_datetime(dim_date["date"], errors='coerce').dt.normalize()

    # Jointures successives
    df1 = pd.merge(df, dim_customers, on="customer_id", how="left")
    df2 = pd.merge(df1, dim_products, on="product_id", how="left")
    df3 = pd.merge(df2, dim_regions, on="region", how="left")
    df4 = pd.merge(df3, dim_date, left_on="transaction_date", right_on="date", how="left")

    # Sélection de colonnes pertinentes
    df_final = df4[[
        "transaction_id", "id_dim_cust", "id_dim_prod", "id_dim_reg", "id_dim_time", "quantity",
        "unit_price", "discount_pct", "payment_method", "sales_channel"
    ]]
    # Conversion et gestion des valeurs nulles
    df_final["id_dim_cust"] = df_final["id_dim_cust"].fillna(0).astype(int)
    df_final["id_dim_prod"] = df_final["id_dim_prod"].fillna(0).astype(int)
    df_final["id_dim_reg"] = df_final["id_dim_reg"].fillna(0).astype(int)
    df_final["id_dim_time"] = df_final["id_dim_time"].fillna(9999).astype(int)
    log_progress(f"Data successfully transformed : {len(df_final)} lignes transformées")
    return df_final


# ---------------------------------------------------------------------------
# Les trois phases du pipeline. Chacune est une tâche du DAG Airflow.
# Les données passent d'une phase à l'autre par des fichiers intermédiaires ;
# chaque fonction retourne le chemin du fichier produit (transmis par XCom).
# ---------------------------------------------------------------------------

# Phase 1 : extraction depuis le fichier CSV et les dimensions
def run_extract():
    log_progress("ETL Job Started")
    log_progress("Extract phase Started")
    try:
        data, dim_customers, dim_products, dim_regions, dim_date = extract()
        print(data.head())

        # Sauvegarde des données brutes et des dimensions pour la phase suivante
        os.makedirs(TMP_DIR, exist_ok=True)
        data.to_pickle(RAW_PATH)
        dim_customers.to_pickle(os.path.join(TMP_DIR, "fact_sales_dim_customers.pkl"))
        dim_products.to_pickle(os.path.join(TMP_DIR, "fact_sales_dim_products.pkl"))
        dim_regions.to_pickle(os.path.join(TMP_DIR, "fact_sales_dim_regions.pkl"))
        dim_date.to_pickle(os.path.join(TMP_DIR, "fact_sales_dim_date.pkl"))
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
        dim_customers = pd.read_pickle(os.path.join(TMP_DIR, "fact_sales_dim_customers.pkl"))
        dim_products = pd.read_pickle(os.path.join(TMP_DIR, "fact_sales_dim_products.pkl"))
        dim_regions = pd.read_pickle(os.path.join(TMP_DIR, "fact_sales_dim_regions.pkl"))
        dim_date = pd.read_pickle(os.path.join(TMP_DIR, "fact_sales_dim_date.pkl"))

        data_transformed = transform(data, dim_customers, dim_products, dim_regions, dim_date)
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
            conflict_columns=["transaction_id"]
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


# Permet toujours de lancer le script seul : python fact_sales.py
if __name__ == "__main__":
    run_etl()