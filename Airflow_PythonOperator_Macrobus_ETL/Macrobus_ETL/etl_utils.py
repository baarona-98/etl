#Importation des bibliothèques nécessaires
import os
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
from datetime import datetime

# Dossier du projet : le .env est cherché ici, quel que soit le dossier courant
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

#Charger les variables d'environnement depuis le .env du projet
load_dotenv(os.path.join(BASE_DIR, ".env"))

#Retourne une fonction log_progress qui écrit dans un fichier donné
def make_logger(log_file):
    def log_progress(message):
        ts = datetime.now().strftime('%Y-%m-%d-%H:%M:%S')
        with open(log_file, "a") as f:
            f.write(f"{ts},{message}\n")
    return log_progress

#Fonction qui crée une connexion à la base de données
def get_engine():
    #Chargement des variables d'environnement
    username = os.getenv('PG_USER')
    password = os.getenv('PG_PASSWORD')
    host     = os.getenv('PG_HOST')
    port     = os.getenv('PG_PORT')
    database = os.getenv('PG_DATABASE')
    #Vérification de mot de passe
    if not password:
        raise ValueError("PG_PASSWORD non défini dans les variables d'environnement")
    #Connexion à une base de données
    conn = f"postgresql+psycopg2://{username}:{password}@{host}:{port}/{database}"
    return create_engine(conn)
    
#Cette fonction permet de charger les données transformées dans leurs tables cibles
def upsert_dataframe(df, table_name, engine, conflict_columns, update_columns=None, chunksize=10000):
    
    """Charge un DataFrame dans une table PostgreSQL via une table temporaire,
    avec upsert (ON CONFLICT DO UPDATE).

    Paramètres :
    - df               : DataFrame à charger
    - table_name       : nom de la table cible
    - engine           : SQLAlchemy engine
    - conflict_columns : liste des colonnes de la clé (ex: ['customer_number'])
    - update_columns   : liste des colonnes à mettre à jour en cas de conflit
                         (par défaut : toutes sauf les colonnes de conflit)
    - chunksize        : taille des lots pour to_sql"""

    temp_table = f"temp_{table_name}"
    columns = list(df.columns)

    if update_columns is None:
        update_columns = [c for c in columns if c not in conflict_columns]

    #Clause ON CONFLICT DO UPDATE SET col=EXCLUDED.col, ...
    set_clause = ", ".join(f"{c}=EXCLUDED.{c}" for c in update_columns)
    conflict_clause = ", ".join(conflict_columns)
    cols_sql = ", ".join(columns)
    try:
        with engine.begin() as conn:
            df.to_sql(temp_table, conn, if_exists='replace', index=False, chunksize=chunksize)
            conn.execute(text(f"""
                INSERT INTO {table_name} ({cols_sql})
                SELECT {cols_sql} FROM {temp_table}
                ON CONFLICT ({conflict_clause}) DO UPDATE SET
                {set_clause}
            """))
            
    finally:
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE IF EXISTS {temp_table}"))