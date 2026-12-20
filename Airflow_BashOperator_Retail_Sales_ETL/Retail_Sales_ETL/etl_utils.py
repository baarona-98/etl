#Importation des bibliothèques nécessaires
import os
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
from datetime import datetime

# Dossier du projet : le .env est cherché ici, quel que soit le dossier courant
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

#Charger les variables d'environnement depuis le .env du projet
load_dotenv(os.path.join(BASE_DIR, ".env"))

#Fonction de logging
def make_logger(log_file):
    """Retourne une fonction log_progress qui écrit dans un fichier donné"""
    def log_progress(message):
        ts = datetime.now().strftime('%Y-%m-%d-%H:%M:%S')
        with open(log_file, "a") as f:
            f.write(f"{ts},{message}\n")
    return log_progress

#Fonction qui crée une connexion à la base de données
def get_engine():
    """Crée une connexion à la base de données"""
    username = os.getenv('PG_USER')
    password = os.getenv('PG_PASSWORD')
    host     = os.getenv('PG_HOST')
    port     = os.getenv('PG_PORT')
    database = os.getenv('PG_DATABASE')

    if not password:
        raise ValueError("PG_PASSWORD non défini dans les variables d'environnement")

    conn = f"postgresql+psycopg2://{username}:{password}@{host}:{port}/{database}"
    return create_engine(conn)

#Fonction upsert_dataframe
def upsert_dataframe(df, table_name, engine, conflict_columns, update_columns=None, chunksize=5000):
    """Charge un DataFrame dans une table PostgreSQL via une table temporaire,
       avec upsert (ON CONFLICT DO UPDATE ou DO NOTHING)"""

    temp_table = f"temp_{table_name}"
    columns = list(df.columns)

    if update_columns is None:
        update_columns = [c for c in columns if c not in conflict_columns]

    conflict_clause = ", ".join(conflict_columns)
    cols_sql = ", ".join(columns)

    # Gérer les deux cas
    if update_columns:
        set_clause = ", ".join(f"{c}=EXCLUDED.{c}" for c in update_columns)
        on_conflict_clause = f"ON CONFLICT ({conflict_clause}) DO UPDATE SET {set_clause}"
    else:
        on_conflict_clause = f"ON CONFLICT ({conflict_clause}) DO NOTHING"
        
    try:
        with engine.begin() as conn:
            df.to_sql(temp_table, conn, if_exists='replace', index=False, chunksize=chunksize)
            conn.execute(text(f"""
                INSERT INTO {table_name} ({cols_sql})
                SELECT {cols_sql} FROM {temp_table}
                {on_conflict_clause}
            """))
    finally:
        with engine.begin() as conn:     
            conn.execute(text(f"DROP TABLE IF EXISTS {temp_table}"))