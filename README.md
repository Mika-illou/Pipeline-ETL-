## Démarrage rapide

### Prérequis
- Docker Desktop installé et démarré
- Git
### 1. Cloner et configurer
```bash
git clone https://github.com/Mika-illou/Pipeline-ETL-.git
cd Pipeline-ETL

# Créer le fichier .env (NE PAS commiter)
touch .env

### 2. Démarrer les services
docker compose up -d

### 3. Accéder aux interfaces
| Service    | URL                      | Identifiants          |
|------------|--------------------------|------------------------|
| Airflow UI | http://localhost:8081    | admin / admin          |
| Spark UI   | http://localhost:8080    | —                      |
| MinIO      | http://localhost:9001    | minioadmin / minioadmin123 |

### 4. Déclencher le pipeline
Dans Airflow UI → DAGs → `etl_pipeline_books` → Trigger DAG

## Structure du projet

etl-pipeline/
├── docker-compose.yml         
├── .env                        
├── requirements.txt
├── pytest.ini
│
├── dags/
│   └── etl_pipeline_dag.py    
│
├── extractors/
│   ├── scraper.py              
│   ├── api_extractor.py        
│   ├── csv_extractor.py    
│   └── sql_extractor.py      
│
├── loaders/
│   └── minio_loader.py         
│
├── spark/
│   └── transform_bronze_to_silver.py  
│
├── tests/
│   ├── test_scraper.py
│   ├── test_csv_extractor.py
│   └── test_minio_loader.py
│
├── config/
│   └── settings.py             
│
└── init/
    └── init_db.sql    


##  Tests

# Tous les tests avec couverture
make test

# Tests rapides (sans couverture)
make test-fast

# Rapport HTML de couverture
make test-coverage


##  Sources de données

### 1. books.toscrape.com (Scraping)
Site de démonstration pour le scraping. Collecte : titre, prix, note (1-5), disponibilité,
image, catégorie, description.

### 2. Open Library API (REST API)
API publique gratuite sans authentification. Collecte des livres par sujet (mystery, fantasy,
romance, biography) : titre, auteurs, année de publication, comptage d'éditions.

### 3. CSV Google Drive
Fichier CSV fourni dans le sujet du projet.

### 4. PostgreSQL (SQL)
Base seed avec 10 auteurs et 10 catégories de référence pour l'enrichissement des données.

## Configuration

Toutes les variables sont dans `.env` :

| Variable                 | Description                   | Défaut          |
|--------------------------|-------------------------------|-----------------|
| `POSTGRES_PASSWORD`      | Mot de passe PostgreSQL       | `airflow_secret_2024` |
| `MINIO_ROOT_PASSWORD`    | Mot de passe MinIO            | `minioadmin123` |
| `FERNET_KEY`             | Clé de chiffrement Airflow    | À régénérer !   |
| `MAX_PAGES`              | Pages max scraping            | `5`             |

> **Régénérer la FERNET_KEY en production** :
> python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"


## DAG Airflow

start
  ├── extract_books ──────► load_bronze_books ──────► spark_transform_books ─┐
  ├── extract_open_library ► load_bronze_open_library ► spark_transform_ol ───┤
  ├── extract_csv ─────────► load_bronze_csv ─────────► spark_transform_csv ──┤
  └── extract_sql ─────────► load_bronze_sql ─────────► spark_transform_sql ──┘
                                                                               │
                                                              validate_pipeline
                                                                               │
                                                                             end


- Planification : `0 2 * * *` (quotidien à 02h00 UTC)
- Retries : 2 tentatives avec délai exponentiel
- `trigger_rule=all_done` sur la validation (résistante aux échecs partiels)

## Arrêter les services

docker compose down

# Supprimer aussi les volumes (données perdues) :
docker compose down -v

