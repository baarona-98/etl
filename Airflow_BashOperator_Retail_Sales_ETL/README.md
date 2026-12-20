# 🛒 Retail Sales ETL - Data Warehouse en étoile orchestré avec Airflow (ETL & Data Engineering)

<!-- Stack technique -->
![Python](https://img.shields.io/badge/Python-3.8%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Pandas](https://img.shields.io/badge/Pandas-ETL-150458?style=for-the-badge&logo=pandas&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.3-017CEE?style=for-the-badge&logo=apache-airflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)

<!-- Métriques du projet -->
![Schema](https://img.shields.io/badge/Schema-Star-blue?style=for-the-badge)
![Transactions](https://img.shields.io/badge/Transactions-120K-blue?style=for-the-badge)
![Customers](https://img.shields.io/badge/Customers-24.8K-blue?style=for-the-badge)

## 📝 Description
Ce projet construit un **entrepôt de données (Data Warehouse) en étoile** pour une entreprise de vente au détail, et l'**orchestre avec Apache Airflow**. Les **120 000 transactions** d'un fichier CSV sont extraites, transformées avec Pandas, puis chargées dans **PostgreSQL** : 4 dimensions (clients, produits, régions, dates) et une table de faits.

**Rôle : Data Engineer.** Le projet met l'accent sur :
- l'**orchestration** : un DAG par table, enchaînés automatiquement par des *Assets* (planification pilotée par les données), avec trois tâches par DAG (extract, transform, load) ;
- l'**idempotence** : chargement par *upsert*, donc relançable sans doublons ;
- l'**intégrité référentielle** : lignes sentinelles pour les valeurs inconnues, aucune clé `NULL` dans la table de faits ;
- la **traçabilité** : un journal horodaté par table, avec les phases et le nombre de lignes.

## 🛠️ Stack Technique
- **Langage** : Python 3.8+ (Pandas, SQLAlchemy, Psycopg2, Python-dotenv)
- **Base de données** : PostgreSQL 16
- **Orchestration** : Apache Airflow 3.3.1 (`LocalExecutor`, DAGs en `BashOperator`)
- **Conteneurisation** : Docker Compose (PostgreSQL, pgAdmin optionnel, Airflow)
- **Environnement** : GitHub Codespaces
- **Source** : `retail_sales_dataset.csv` (120 000 lignes, 17 colonnes)

## 🔄 Pipeline
Chaque table a son DAG, composé de trois tâches :

1. **Extract** : lecture du CSV (et, pour la table de faits, des quatre dimensions déjà chargées dans PostgreSQL)
2. **Transform** : nettoyage, typage, dédoublonnage sur la clé métier, jointures avec les dimensions pour résoudre les clés
3. **Load** : chargement dans PostgreSQL via `upsert_dataframe()` (table temporaire + `INSERT ... ON CONFLICT`)

Les phases communiquent par des fichiers intermédiaires (`tmp/*.pkl`). Chaque tâche appelle la fonction de phase du script (`run_extract`, `run_transform`, `run_load`) par `python -c`, depuis le dossier du projet.

### Enchaînement des DAGs par Assets
Un DAG ne démarre que lorsque les données dont il dépend ont été chargées. Chaque tâche `load` d'une dimension publie un Asset ; la table de faits attend les trois :

```mermaid
flowchart LR
    C["dim_customers_pipeline<br/>@daily"] -- dim_customers_ready --> F["fact_sales_pipeline"]
    P["dim_products_pipeline<br/>@daily"] -- dim_products_ready --> F
    R["dim_regions_pipeline<br/>@daily"] -- dim_regions_ready --> F
```

| DAG | Déclenchement | Asset consommé | Asset produit |
|---|---|---|---|
| `dim_customers_pipeline` | `@daily` | | `dim_customers_ready` |
| `dim_products_pipeline` | `@daily` | | `dim_products_ready` |
| `dim_regions_pipeline` | `@daily` | | `dim_regions_ready` |
| `fact_sales_pipeline` | Asset | `dim_customers_ready` **et** `dim_products_ready` **et** `dim_regions_ready` | |

Les trois dimensions s'exécutent en parallèle ; la table de faits démarre quand elles sont toutes à jour.

## 🗂️ Modélisation des données
Le schéma suit une modélisation **en étoile** : une table de faits au centre, reliée directement à quatre dimensions.

![Schéma en étoile](schema_star.png)

### Table de faits
- **`fact_sales`** : une ligne par transaction (clé primaire `transaction_id`), avec les mesures (`quantity`, `unit_price`, `discount_pct`), les attributs de la transaction (`payment_method`, `sales_channel`) et les clés étrangères vers les quatre dimensions. Quatre index accélèrent les jointures.
- Le montant d'une vente n'est pas stocké : il est calculé à la lecture (`quantity × unit_price × (1 − discount_pct / 100)`).

### Tables de dimension
| Table | Contenu |
|---|---|
| `dim_customers` | Clients : identifiant, genre, tranche d'âge, segment |
| `dim_products` | Produits : identifiant, nom, catégorie, marque |
| `dim_regions` | Régions géographiques |
| `dim_date` | Dates du 1er janvier 2023 au 31 décembre 2027 (1 826 jours) : année, trimestre, mois, jour de la semaine, indicateur de week-end |

`dim_date` est générée en SQL (`generate_series`), sans fichier source.

### Lignes sentinelles
Elles évitent les `NULL` dans la table de faits et préservent l'exactitude des agrégats :

| Table | Valeur | Rôle |
|---|---|---|
| `dim_customers` | `id_dim_cust = 0` | Client inconnu |
| `dim_products` | `id_dim_prod = 0` | Produit inconnu |
| `dim_regions` | `id_dim_reg = 0` | Région inconnue |
| `dim_date` | `id_dim_time = 9999` | Date inconnue (`1900-01-01`) |

## 📥 Données source
`retail_sales_dataset.csv` contient 120 000 transactions décrites par 17 colonnes (transaction, date, client, produit, quantité, prix, remise, paiement, canal, région). Le fichier ne contient aucune valeur manquante, et les 120 000 identifiants de transaction sont uniques.

### Points de qualité traités par le pipeline
- **Dédoublonnage des dimensions** : chaque dimension est construite à partir des colonnes du CSV, puis dédoublonnée sur sa clé métier (`customer_id`, `product_id`, `region`).
- **Valeurs inconnues** : un client, un produit ou une région introuvable est rattaché à la ligne sentinelle `0`, une date introuvable à `9999`.
- **Couverture des dates** : toutes les transactions (du 1er janvier 2024 au 30 décembre 2025) tombent dans la plage de `dim_date`.
- **Taille des colonnes** : aucune valeur ne dépasse les longueurs définies dans le schéma SQL.

## 📊 Résultats clés
Chiffres calculés à partir du CSV (montant = quantité × prix unitaire × (1 − remise), dans la monnaie du fichier source) :

- **120 000 transactions** du 1er janvier 2024 au 30 décembre 2025
- **24 784 clients**, **120 produits** répartis en 8 catégories, **5 régions**
- **Chiffre d'affaires total : 45,36 millions**, soit un panier moyen de 377,98
- **Ventes équilibrées** entre canaux (Mobile App, In-Store, Online : environ 40 000 transactions chacun) et entre moyens de paiement (cinq modes, environ 24 000 transactions chacun)

| Année | Transactions | Chiffre d'affaires |
|---|---|---|
| 2024 | 60 102 | 22,79 millions |
| 2025 | 59 898 | 22,57 millions |

| Région | Transactions | Chiffre d'affaires |
|---|---|---|
| Central | 24 244 | 9,24 millions |
| West | 23 950 | 9,11 millions |
| North | 24 075 | 9,05 millions |
| South | 24 066 | 8,99 millions |
| East | 23 665 | 8,97 millions |

### Volumes attendus après chargement
Utile pour vérifier qu'un pipeline s'est bien déroulé (sentinelles incluses) :

| Table | Lignes |
|---|---|
| `dim_customers` | 24 785 |
| `dim_products` | 121 |
| `dim_regions` | 6 |
| `dim_date` | 1 827 |
| `fact_sales` | 120 000 |

### Tests de qualité des données

Le fichier `retail_sales_quality_checks.sql` contient les requêtes de vérification à exécuter **manuellement** après chargement (via `psql` ou pgAdmin)

Pour l'exécuter :

```bash
docker compose exec -T postgres psql -U airflow -d retail_sales_db < Retail_Sales_ETL/retail_sales_quality_checks.sql
```

### Analyses SQL
Le fichier `retail_sales_scripts.sql` contient quatre requêtes analytiques :
- transactions et montant total des ventes par région
- transactions par région et par année
- top 10 des produits les plus vendus
- top 10 des meilleurs clients (par montant)

Pour l'exécuter :

```bash
docker compose exec -T postgres psql -U airflow -d retail_sales_db < Retail_Sales_ETL/retail_sales_scripts.sql
```

## 🚀 Lancer le projet

### Prérequis
- Docker et Docker Compose v2, ou GitHub Codespaces
- Le fichier `retail_sales_dataset.csv` dans `Retail_Sales_ETL/`

### 1. Configurer les variables d'environnement
Deux fichiers `.env` sont nécessaires. Ils contiennent des secrets : **ne les commitez jamais** (ajoutez-les à `.gitignore`).

**`.env` à la racine** (lu par Docker Compose) :
```bash
cat > .env <<EOF
AIRFLOW_UID=$(id -u)
POSTGRES_USER=airflow
POSTGRES_PASSWORD=$(openssl rand -hex 12)
POSTGRES_DB=airflow
PGADMIN_EMAIL=admin@example.com
PGADMIN_PASSWORD=$(openssl rand -hex 12)
AIRFLOW_ADMIN_USER=airflow
AIRFLOW_ADMIN_PASSWORD=$(openssl rand -hex 12)
AIRFLOW_FERNET_KEY=$(python3 -c 'import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())')
AIRFLOW_JWT_SECRET=$(openssl rand -hex 32)
EOF
```

**`Retail_Sales_ETL/.env`** (lu par les scripts ETL, dans les conteneurs) :
```bash
cat > Retail_Sales_ETL/.env <<EOF
PG_USER=airflow
PG_PASSWORD=$(grep '^POSTGRES_PASSWORD=' .env | cut -d= -f2-)
PG_HOST=postgres
PG_PORT=5432
PG_DATABASE=retail_sales_db
EOF
```
Dans Docker, `PG_HOST=postgres` et `PG_PORT=5432` désignent le service PostgreSQL sur le réseau interne. Pour lancer un script à la main depuis le terminal (hors Airflow), utilisez `PG_HOST=localhost` et `PG_PORT=5433` (port publié sur la machine hôte).

### 2. Démarrer PostgreSQL et créer l'entrepôt
```bash
docker compose up -d postgres
docker compose exec -T postgres psql -U airflow -d postgres < Retail_Sales_ETL/create_tables.sql
```
Cette commande, à exécuter **une seule fois**, crée la base `retail_sales_db`, les tables, `dim_date` et les lignes sentinelles.

### 3. Initialiser et démarrer Airflow
```bash
mkdir -p dags logs plugins config
docker compose build                              # construit l'image custom (une seule fois)
docker compose --profile init up airflow-init     # une seule fois
docker compose up -d
```

### 4. Lancer les pipelines
1. Ouvrir l'interface Airflow (port **8081**) et se connecter avec `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`.
2. **Activer (dépauser) les quatre DAGs** : ils sont créés en pause.
3. Déclencher manuellement `dim_customers_pipeline`, `dim_products_pipeline` et `dim_regions_pipeline` (sinon, ils démarrent au prochain passage du `@daily`). `fact_sales_pipeline` démarre seul quand les trois sont terminés.

### 5. Vérifier le chargement
```bash
docker compose exec postgres psql -U airflow -d retail_sales_db -c "SELECT 'dim_customers' AS table_name, count(*) FROM dim_customers UNION ALL SELECT 'fact_sales', count(*) FROM fact_sales;"
```
Comparez avec les volumes attendus ci-dessus. Chaque table a aussi un journal (`*_log.txt`) dans `Retail_Sales_ETL/`.

### Option : pgAdmin
```bash
docker compose --profile tools up -d
```
Interface sur le port 5050 ; serveur `postgres`, port `5432`.

### Lancer un script sans Airflow
Chaque script reste exécutable seul et enchaîne ses trois phases (avec `PG_HOST=localhost` et `PG_PORT=5433`, dimensions d'abord) :
```bash
cd Retail_Sales_ETL
python dim_customers.py
python dim_products.py
python dim_regions.py
python fact_sales.py
```

## 📁 Structure du projet
```
Airflow_BashOperator_Retail_Sales_ETL/
├── docker-compose.yaml            # PostgreSQL, pgAdmin (optionnel), Airflow
├── .env                           # Secrets Docker Compose / Airflow (non versionné)
├── Dockerfile                     # Image custom (installe les dépendances) 
├── requirements.txt               # Dépendances python supplémentaires
├── schema_star.png                # Diagramme du schéma en étoile
│
├── dags/                          # DAGs Airflow (un par table)
│   ├── dag_dim_customers.py
│   ├── dag_dim_products.py
│   ├── dag_dim_regions.py
│   └── dag_fact_sales.py
│
└── Retail_Sales_ETL/
    ├── create_tables.sql                  # Schéma, sentinelles et dim_date
    ├── etl_utils.py                       # Connexion, journalisation, upsert
    ├── dim_customers.py                   # ETL de la dimension clients
    ├── dim_products.py                    # ETL de la dimension produits
    ├── dim_regions.py                     # ETL de la dimension régions
    ├── fact_sales.py                      # ETL de la table de faits
    ├── retail_sales_scripts.sql           # Requêtes analytiques
    ├── retail_sales_quality_checks.sql    # Tests de qualité (volumes, sentinelles, doublons, intégrité)
    ├── retail_sales_dataset.csv           # Fichier source
    ├── .env                               # Accès PostgreSQL des scripts (non versionné)
    ├── tmp/                               # (Généré) fichiers intermédiaires entre les phases
    └── *_log.txt                          # (Généré) un journal par table
```

## 🧠 Choix techniques
- **Planification pilotée par les données (Assets)** plutôt que par l'horloge : la table de faits ne démarre qu'une fois ses trois dimensions à jour, sans délais arbitraires entre DAGs.
- **Trois tâches par table** : en cas d'échec, seule la phase concernée est relancée (une relance automatique après 2 minutes, délai d'exécution maximal de 10 minutes, 15 pour la table de faits).
- **Chemins absolus** dans les scripts (relatifs au dossier du projet) : ils fonctionnent depuis un terminal comme depuis Airflow.
- **Upsert idempotent** : relancer un DAG met à jour les lignes existantes sans créer de doublons.
- **Montant calculé à la lecture** plutôt que stocké : la table de faits garde uniquement les mesures de base.

## ⚠️ Limites connues et pistes d'amélioration
- **Attributs clients variables** : dans ce jeu de données, 23 735 des 24 784 clients ont des valeurs de genre, de tranche d'âge ou de segment qui diffèrent d'une transaction à l'autre. La dimension conserve la dernière valeur rencontrée. Pour conserver l'historique, il faudrait une dimension à évolution lente (SCD de type 2).
- Les fichiers intermédiaires (`pickle`) supposent que les trois tâches partagent le même disque, ce qui est le cas avec `LocalExecutor` et un volume Docker. Avec un exécuteur distribué, il faudrait un stockage partagé ou un format comme Parquet.
- Les dépendances Python sont installées à chaque démarrage des conteneurs. Une image Docker personnalisée serait plus rapide et reproductible.
- Les identifiants de DAG (`dim_customers_pipeline`, `dim_products_pipeline`) et d'Assets (`dim_customers_ready`, `dim_products_ready`) sont identiques à ceux d'un autre projet de ce dépôt (Macrobus). Dans une même instance Airflow, il faut les préfixer (par exemple `retail_`).

## 👤 Auteur
Arona Ba

- GitHub : https://github.com/baarona-98
- LinkedIn : https://linkedin.com/in/arona-ba-a440101b1
