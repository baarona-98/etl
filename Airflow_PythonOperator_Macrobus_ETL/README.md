# 🚌 Macrobus ETL - Data Warehouse en flocon orchestré avec Airflow (ETL & Data Engineering)

<!-- Stack technique -->
![Python](https://img.shields.io/badge/Python-3.8%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Pandas](https://img.shields.io/badge/Pandas-ETL-150458?style=for-the-badge&logo=pandas&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.3-017CEE?style=for-the-badge&logo=apache-airflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)

<!-- Métriques du projet -->
![Schema](https://img.shields.io/badge/Schema-Snowflake-blue?style=for-the-badge)
![Orders](https://img.shields.io/badge/Orders-100K-blue?style=for-the-badge)
![Order lines](https://img.shields.io/badge/Order_lines-610K-blue?style=for-the-badge)

## 📝 Description
Ce projet construit un **entrepôt de données (Data Warehouse) en flocon (snowflake)** pour l'entreprise de vente au détail Macrobus, et l'**orchestre avec Apache Airflow**. Les données d'un fichier Excel multi-feuilles (`ORDERS.xlsx`, 100 332 commandes) sont extraites, transformées avec Pandas, puis chargées dans **PostgreSQL** : 5 dimensions hiérarchisées, une dimension de dates et une table de faits.

**Rôle : Data Engineer.** Le projet met l'accent sur :
- l'**orchestration** : un DAG par table, enchaînés automatiquement par des *Assets* (planification pilotée par les données), avec trois tâches par DAG (extract, transform, load) ;
- l'**idempotence** : chargement par *upsert*, donc relançable sans doublons ;
- l'**intégrité référentielle** : lignes sentinelles pour les valeurs inconnues, aucune clé `NULL` dans les jointures ;
- la **traçabilité** : un journal horodaté par table, avec les phases et le nombre de lignes.

## 🛠️ Stack Technique
- **Langage** : Python 3.8+ (Pandas, SQLAlchemy, Psycopg2, Openpyxl, Python-dotenv)
- **Base de données** : PostgreSQL 16
- **Orchestration** : Apache Airflow 3.3.1 (`LocalExecutor`, DAGs en `PythonOperator`)
- **Conteneurisation** : Docker Compose (PostgreSQL, pgAdmin optionnel, Airflow)
- **Environnement** : GitHub Codespaces (4 cœurs, 16 Go de RAM)
- **Source** : `ORDERS.xlsx` (8 feuilles, dont 7 utilisées)

## 🔄 Pipeline
Chaque table a son DAG, composé de trois tâches :

1. **Extract** : lecture de la feuille Excel (ou des dimensions déjà chargées pour la table de faits)
2. **Transform** : nettoyage, typage, jointures avec les dimensions déjà chargées, résolution des clés
3. **Load** : chargement dans PostgreSQL via `upsert_dataframe()` (table temporaire + `INSERT ... ON CONFLICT`)

Les phases communiquent par des fichiers intermédiaires (`tmp/*.pkl`) ; chaque tâche retourne le chemin de son fichier, transmis à la suivante par XCom.

### Enchaînement des DAGs par Assets
Un DAG ne démarre que lorsque les données dont il dépend ont été chargées. Chaque tâche `load` publie un Asset ; le DAG suivant le consomme :

```mermaid
flowchart LR
    O["dim_offices_pipeline<br/>@daily"] -- dim_offices_ready --> E["dim_employees_pipeline"]
    E -- dim_employees_ready --> C["dim_customers_pipeline"]
    P["dim_productlines_pipeline<br/>@daily"] -- dim_productlines_ready --> PR["dim_products_pipeline"]
    C -- dim_customers_ready --> F["fact_orders_pipeline"]
    PR -- dim_products_ready --> F
```

| DAG | Déclenchement | Asset consommé | Asset produit |
|---|---|---|---|
| `dim_offices_pipeline` | `@daily` | | `dim_offices_ready` |
| `dim_productlines_pipeline` | `@daily` | | `dim_productlines_ready` |
| `dim_employees_pipeline` | Asset | `dim_offices_ready` | `dim_employees_ready` |
| `dim_products_pipeline` | Asset | `dim_productlines_ready` | `dim_products_ready` |
| `dim_customers_pipeline` | Asset | `dim_employees_ready` | `dim_customers_ready` |
| `fact_orders_pipeline` | Asset | `dim_customers_ready` **et** `dim_products_ready` | |

Les deux branches (bureaux et lignes de produits) se déroulent en parallèle ; la table de faits attend les deux.

## 🗂️ Modélisation des données
Le schéma suit une modélisation en **flocon** : il étend le schéma en étoile en normalisant certaines dimensions en plusieurs tables reliées entre elles.

![Schéma en flocon](schema_snowflake.png)

### Table de faits
- **`fact_orders`** : une ligne par ligne de commande (clé primaire `order_number` + `order_line_number`), avec les mesures (quantité, prix unitaire) et les clés étrangères vers les dimensions. Trois clés de dates (commande, requise, expédiée) permettent l'analyse logistique. Cinq index accélèrent les jointures.

### Tables de dimension
| Table | Contenu | Dépend de |
|---|---|---|
| `dim_offices` | Bureaux : ville, pays, territoire (NA, EMEA, APAC) | |
| `dim_employees` | Employés : poste, bureau de rattachement | `dim_offices` |
| `dim_customers` | Clients : coordonnées, pays, limite de crédit, vendeur associé | `dim_employees` |
| `dim_productlines` | Lignes de produits : description textuelle | |
| `dim_products` | Produits : nom, description, stock, prix d'achat, MSRP | `dim_productlines` |
| `dim_date` | Dates du 1er janvier 2003 au 31 décembre 2013 (4 018 jours) : année, trimestre, mois, jour de la semaine, indicateur de week-end | |

**`dim_date`** est statique (2003–2013). Pour des données hors de cette plage, élargir dynamiquement la plage dans `scripts_tables.sql`.

Deux hiérarchies :
- **Géographique** : `dim_offices` ← `dim_employees` ← `dim_customers`
- **Produit** : `dim_productlines` ← `dim_products`

### Lignes sentinelles
Elles évitent les `NULL` dans les jointures et préservent l'exactitude des agrégats :

| Table | Valeur | Rôle |
|---|---|---|
| `dim_offices` | `id_dim_off = 0` | Bureau inconnu |
| `dim_employees` | `EMP0000` | Employé inconnu (clients sans vendeur) |
| `dim_customers` | `CUST0000` | Client inconnu |
| `dim_productlines` | `id_dim_prodline = 0` | Ligne de produits inconnue |
| `dim_products` | `id_dim_prod = 0` | Produit inconnu |
| `dim_date` | `id_dim_time = 9999` | Date inconnue (ex. commande non expédiée) |

Les identifiants métier `EMP####` et `CUST####` sont générés par des **triggers PostgreSQL** à partir de séquences. `dim_date` est générée en SQL (`generate_series`), sans fichier source.

## 📥 Données source
`ORDERS.xlsx` contient huit feuilles ; sept alimentent l'entrepôt (la feuille `payments`, 80 079 lignes, n'est pas utilisée).

| Feuille | Lignes | Table cible |
|---|---|---|
| `orders` + `orderdetails` | 100 332 commandes, 610 445 lignes | `fact_orders` |
| `customers` | 128 | `dim_customers` |
| `products` | 110 | `dim_products` |
| `productlines` | 7 | `dim_productlines` |
| `employees` | 23 | `dim_employees` |
| `offices` | 7 | `dim_offices` |

### Qualité des données traitée par le pipeline
- **Dates stockées en texte** : 100 000 des 100 332 dates de commande sont du texte ; elles sont converties en dates (`pd.to_datetime`).
- **Commandes non expédiées** : 20 214 dates d'expédition vides (122 687 lignes de faits), rattachées à la date sentinelle `9999`.
- **Clients sans vendeur** : 22 clients sur 128, rattachés à `EMP0000`.
- **Produits inconnus** : 4 lignes de commande référencent un produit absent de `products`, rattachées au produit sentinelle `0`.
- **Territoires** : les territoires manquants ou non standard sont réaffectés par pays (USA et Canada → NA, France et UK → EMEA, Japon et Australie → APAC).

## 📊 Résultats clés
Chiffres calculés à partir de `ORDERS.xlsx` (montant = quantité × prix unitaire, dans la monnaie du fichier source) :

- **100 332 commandes** et **610 445 lignes** sur la période 2003-2009, **128 clients**, **110 produits**, **7 bureaux**
- **Chiffre d'affaires total : 2,49 milliards**
- **Croissance continue** : de 8 003 commandes en 2003 à 21 149 en 2009
- **Statuts** : 74,8 % de commandes expédiées (75 078), 8,0 % annulées (8 067)

| Territoire | Commandes | Chiffre d'affaires |
|---|---|---|
| EMEA | 40 513 | 1,01 milliard |
| NA | 30 928 | 771 millions |
| Inconnu (clients sans vendeur) | 17 175 | 426 millions |
| APAC | 11 716 | 291 millions |

### Volumes attendus après chargement
Utile pour vérifier qu'un pipeline s'est bien déroulé (sentinelles incluses) :

| Table | Lignes |
|---|---|
| `dim_offices` | 8 |
| `dim_productlines` | 8 |
| `dim_employees` | 24 |
| `dim_products` | 111 |
| `dim_customers` | 129 |
| `dim_date` | 4 019 |
| `fact_orders` | 610 445 |

### Tests de qualité des données

Le fichier `macrobus_quality_checks.sql` contient les requêtes de vérification à exécuter **manuellement** après chargement (via `psql` ou pgAdmin)

Pour l'exécuter :

```bash
docker compose exec -T postgres psql -U airflow -d macrobus_db < Macrobus_ETL/macrobus_quality_checks.sql
```

### Analyses SQL avancées
Le fichier `macrobus_scripts.sql` contient les requêtes analytiques :
- **GROUPING SETS** : agrégation par année OU par pays
- **ROLLUP** : agrégation hiérarchique année → pays avec sous-totaux
- **CUBE** : toutes les combinaisons année × pays
- **Vue matérialisée `macrobus_stats`** : commandes et montants par territoire, pour accélérer l'analyse

Pour l'exécuter :

```bash
docker compose exec -T postgres psql -U airflow -d macrobus_db < Macrobus_ETL/macrobus_scripts.sql
```

## 🚀 Lancer le projet

### Prérequis
- Docker et Docker Compose v2, ou GitHub Codespaces (4 cœurs, 16 Go de RAM)
- Le fichier `ORDERS.xlsx` dans `Macrobus_ETL/`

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

**`Macrobus_ETL/.env`** (lu par les scripts ETL, dans les conteneurs) :
```bash
cat > Macrobus_ETL/.env <<EOF
PG_USER=airflow
PG_PASSWORD=$(grep '^POSTGRES_PASSWORD=' .env | cut -d= -f2-)
PG_HOST=postgres
PG_PORT=5432
PG_DATABASE=macrobus_db
EOF
```
`PG_HOST=postgres` est le nom du service PostgreSQL dans Docker. Pour lancer un script à la main depuis un terminal (hors Airflow), utilisez `PG_HOST=localhost`.

### 2. Démarrer PostgreSQL et créer l'entrepôt
```bash
docker compose up -d postgres
docker compose exec -T postgres psql -U airflow -d postgres < Macrobus_ETL/scripts_tables.sql
```
Cette commande, à exécuter **une seule fois**, crée la base `macrobus_db`, les tables, les séquences, les triggers, `dim_date` et les lignes sentinelles.

### 3. Initialiser et démarrer Airflow
```bash
mkdir -p dags logs plugins config
docker compose build                              # construit l'image custom (une seule fois)
docker compose --profile init up airflow-init     # une seule fois
docker compose up -d
```

### 4. Lancer les pipelines
1. Ouvrir l'interface Airflow (port 8080) et se connecter avec `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`.
2. **Activer (dépauser) les six DAGs** : ils sont créés en pause.
3. Déclencher manuellement `dim_offices_pipeline` et `dim_productlines_pipeline` (sinon, ils démarrent au prochain passage du `@daily`). Les quatre autres DAGs s'enchaînent seuls grâce aux Assets.

### 5. Vérifier le chargement
```bash
docker compose exec postgres psql -U airflow -d macrobus_db -c "SELECT 'dim_customers' AS table_name, count(*) FROM dim_customers UNION ALL SELECT 'fact_orders', count(*) FROM fact_orders;"
```
Comparez avec les volumes attendus ci-dessus. Chaque table a aussi un journal (`*_log.txt`) dans `Macrobus_ETL/`.

### Option : pgAdmin
```bash
docker compose --profile tools up -d
```
Interface sur le port 5050 ; serveur `postgres`, port `5432`.

### Lancer un script sans Airflow
Chaque script reste exécutable seul et enchaîne ses trois phases (avec `PG_HOST=localhost` et dans l'ordre des dépendances : bureaux et lignes de produits, puis employés et produits, puis clients, puis commandes) :
```bash
cd Macrobus_ETL
python dim_offices.py
python dim_productlines.py
python dim_employees.py
python dim_products.py
python dim_customers.py
python fact_orders.py
```

## 📁 Structure du projet
```
Airflow_PythonOperator_Macrobus_ETL/
├── docker-compose.yaml            # PostgreSQL, pgAdmin (optionnel), Airflow
├── .env                           # Secrets Docker Compose / Airflow (non versionné)
├── Dockerfile                     # Image custom (installe les dépendances) 
├── requirements.txt               # Dépendances python supplémentaires 
├── schema_snowflake.png           # Diagramme du schéma en flocon          
│
├── dags/                          # DAGs Airflow (un par table)
│   ├── dag_dim_offices.py
│   ├── dag_dim_productlines.py
│   ├── dag_dim_employees.py
│   ├── dag_dim_products.py
│   ├── dag_dim_customers.py
│   └── dag_fact_orders.py
│
└── Macrobus_ETL/
    ├── scripts_tables.sql              # Schéma, triggers, sentinelles et dim_date
    ├── etl_utils.py                    # Connexion, journalisation, upsert
    ├── dim_offices.py                  # ETL de la dimension bureaux
    ├── dim_productlines.py             # ETL de la dimension lignes de produits
    ├── dim_employees.py                # ETL de la dimension employés
    ├── dim_products.py                 # ETL de la dimension produits
    ├── dim_customers.py                # ETL de la dimension clients
    ├── fact_orders.py                  # ETL de la table de faits
    ├── macrobus_scripts.sql            # Requêtes analytiques (GROUPING SETS, ROLLUP, CUBE)
    ├── macrobus_quality_checks.sql     # Tests de qualité (volumes, sentinelles, doublons, intégrité)
    ├── ORDERS.xlsx                     # Fichier source
    ├── .env                            # Accès PostgreSQL des scripts (non versionné)
    ├── tmp/                            # (Généré) fichiers intermédiaires entre les phases
    └── *_log.txt                       # (Généré) un journal par table
```

## 🧠 Choix techniques
- **Planification pilotée par les données (Assets)** plutôt que par l'horloge : la table de faits ne démarre qu'une fois ses dimensions à jour, sans délais arbitraires entre DAGs.
- **Trois tâches par table** : en cas d'échec, seule la phase concernée est relancée (une relance automatique après 2 minutes, délai d'exécution maximal de 10 minutes).
- **Chemins absolus** dans les scripts (relatifs au dossier du projet) : ils fonctionnent depuis un terminal comme depuis Airflow.
- **Upsert idempotent** : relancer un DAG met à jour les lignes existantes sans créer de doublons.

## ⚠️ Limites connues et pistes d'amélioration
- Les fichiers intermédiaires (`pickle`) supposent que les trois tâches partagent le même disque, ce qui est le cas avec `LocalExecutor` et un volume Docker. Avec un exécuteur distribué, il faudrait un stockage partagé ou un format comme Parquet.
- Les identifiants de DAG (`dim_customers_pipeline`, `dim_products_pipeline`) peuvent entrer en conflit avec ceux d'un autre projet chargé dans la même instance Airflow ; préfixer par `macrobus_` règle le problème.
- La feuille `payments` du fichier source n'est pas encore exploitée.

## 👤 Auteur
Arona Ba

- GitHub : https://github.com/baarona-98
- LinkedIn : https://linkedin.com/in/arona-ba-a440101b1
