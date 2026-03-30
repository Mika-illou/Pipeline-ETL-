
from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago


for path in ["/opt/airflow/extractors", "/opt/airflow/loaders",
             "/opt/airflow/spark_jobs", "/opt/airflow/config"]:
    if path not in sys.path:
        sys.path.insert(0, path)

logger = logging.getLogger(__name__)



DEFAULT_ARGS = {
    "owner":            "etl_team",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=2),
}



MINIO_CONF = {
    "endpoint":   os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
    "access_key": os.getenv("MINIO_ROOT_USER", "minioadmin"),
    "secret_key": os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"),
}
BRONZE_BUCKET = os.getenv("MINIO_BUCKET_BRONZE", "bronze")
SILVER_BUCKET = os.getenv("MINIO_BUCKET_SILVER", "silver")
MAX_PAGES     = int(os.getenv("MAX_PAGES", "5"))




def task_extract_books(**context):
    """Scrape books.toscrape.com et pousse les données via XCom."""
    from scraper import extract_books

    books_url = os.getenv("BOOKS_SCRAPE_URL", "https://books.toscrape.com/")
    logger.info(f"Démarrage scraping : {books_url} (max {MAX_PAGES} pages)")

    data = extract_books(base_url=books_url, max_pages=MAX_PAGES)
    if not data:
        raise ValueError("Scraping books.toscrape : aucune donnée extraite")

    logger.info(f"Scraping terminé : {len(data)} livres")
    context["ti"].xcom_push(key="books_count", value=len(data))
    return data  


def task_extract_open_library(**context):
    """Extrait des données via l'API Open Library."""
    from api_extractor import extract_open_library

    subjects = ["mystery", "fantasy", "romance", "biography"]
    logger.info(f"Extraction Open Library, sujets : {subjects}")

    data = extract_open_library(subjects=subjects, limit_per_subject=20)
    if not data:
        raise ValueError("Open Library API : aucune donnée extraite")

    logger.info(f"Open Library : {len(data)} livres extraits")
    context["ti"].xcom_push(key="open_library_count", value=len(data))
    return data


def task_extract_csv(**context):
    """Télécharge et parse le fichier CSV Google Drive."""
    from csv_extractor import extract_csv

    logger.info("Extraction CSV depuis Google Drive...")
    data = extract_csv()

    if not data:
        logger.warning("CSV : aucune donnée extraite — tâche ignorée (non bloquante)")
        context["ti"].xcom_push(key="csv_count", value=0)
        return []

    logger.info(f"CSV : {len(data)} enregistrements extraits")
    context["ti"].xcom_push(key="csv_count", value=len(data))
    return data


def task_extract_sql(**context):
    """Extrait les données de référence depuis PostgreSQL."""
    from sql_extractor import extract_authors, extract_categories

    pg_host = os.getenv("POSTGRES_HOST", "postgres")
    pg_user = os.getenv("POSTGRES_USER", "airflow")
    pg_pass = os.getenv("POSTGRES_PASSWORD", "airflow_secret_2024")

    authors    = extract_authors(host=pg_host, user=pg_user, password=pg_pass, db="source_data")
    categories = extract_categories(host=pg_host, user=pg_user, password=pg_pass, db="source_data")

    logger.info(f"SQL : {len(authors)} auteurs, {len(categories)} catégories extraits")
    context["ti"].xcom_push(key="sql_authors_count",    value=len(authors))
    context["ti"].xcom_push(key="sql_categories_count", value=len(categories))
    return {"authors": authors, "categories": categories}


def task_load_bronze_books(**context):
    """Charge les données books dans Bronze (MinIO/JSON)."""
    from minio_loader import MinIOLoader

    data = context["ti"].xcom_pull(task_ids="extract_books")
    if not data:
        raise ValueError("Aucune donnée books à charger en Bronze")

    loader = MinIOLoader(**MINIO_CONF)
    path   = loader.upload_json(data, source="books_toscrape", bucket=BRONZE_BUCKET)
    logger.info(f"Bronze books : {path}")
    context["ti"].xcom_push(key="bronze_books_path", value=path)
    return path


def task_load_bronze_open_library(**context):
    """Charge les données Open Library dans Bronze."""
    from minio_loader import MinIOLoader

    data = context["ti"].xcom_pull(task_ids="extract_open_library")
    if not data:
        raise ValueError("Aucune donnée Open Library à charger en Bronze")

    loader = MinIOLoader(**MINIO_CONF)
    path   = loader.upload_json(data, source="open_library_api", bucket=BRONZE_BUCKET)
    logger.info(f"Bronze Open Library : {path}")
    context["ti"].xcom_push(key="bronze_ol_path", value=path)
    return path


def task_load_bronze_csv(**context):
    """Charge les données CSV dans Bronze."""
    from minio_loader import MinIOLoader

    data = context["ti"].xcom_pull(task_ids="extract_csv")
    if not data:
        logger.warning("Pas de données CSV à charger — tâche ignorée")
        return None

    loader = MinIOLoader(**MINIO_CONF)
    path   = loader.upload_json(data, source="csv_google_drive", bucket=BRONZE_BUCKET)
    logger.info(f"Bronze CSV : {path}")
    context["ti"].xcom_push(key="bronze_csv_path", value=path)
    return path


def task_load_bronze_sql(**context):
    """Charge les données SQL dans Bronze."""
    from minio_loader import MinIOLoader

    sql_data = context["ti"].xcom_pull(task_ids="extract_sql")
    if not sql_data:
        raise ValueError("Aucune donnée SQL à charger en Bronze")

    loader = MinIOLoader(**MINIO_CONF)
    paths  = {}

    for table_name, records in sql_data.items():
        if records:
            path = loader.upload_json(records, source=f"sql_{table_name}", bucket=BRONZE_BUCKET)
            paths[table_name] = path
            logger.info(f"Bronze SQL/{table_name} : {path}")

    context["ti"].xcom_push(key="bronze_sql_paths", value=paths)
    return paths


def task_spark_transform(source: str, bronze_path_xcom_key: str):
    """Factory qui génère une fonction de transformation Spark pour une source donnée."""

    def _transform(**context):
        import subprocess

        bronze_path = context["ti"].xcom_pull(key=bronze_path_xcom_key,
                                               task_ids=f"load_bronze_{source}")
        if not bronze_path:
            logger.warning(f"Pas de chemin Bronze pour '{source}', transformation ignorée")
            return None

        s3a_path = bronze_path.replace("s3://", "s3a://")

        cmd = [
            "spark-submit",
            "--master", os.getenv("SPARK_MASTER_URL", "local[*]"),
            "/opt/airflow/spark_jobs/transform_bronze_to_silver.py",
            "--source",        source,
            "--input-path",    s3a_path,
            "--output-bucket", SILVER_BUCKET,
        ]

        logger.info(f"Lancement Spark : {' '.join(cmd)}")
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)

        if result.returncode != 0:
            logger.error(f"Spark STDERR : {result.stderr}")
            raise RuntimeError(f"spark-submit échoué pour source '{source}' (code {result.returncode})")

        logger.info(f"Spark stdout : {result.stdout[-500:]}")  
        return True

    _transform.__name__ = f"spark_transform_{source}"
    return _transform


def task_validate_pipeline(**context):
    """
    Contrôle qualité final :
    - Vérifie que chaque source a des données dans Bronze
    - Vérifie les comptages minimum
    - Log un résumé du pipeline
    """
    ti      = context["ti"]
    results = {}
    issues  = []

    checks = {
        "books_toscrape":   ("extract_books",        "books_count",          10),
        "open_library":     ("extract_open_library",  "open_library_count",   5),
        "csv":              ("extract_csv",           "csv_count",            0),  
        "sql_authors":      ("extract_sql",           "sql_authors_count",    5),
        "sql_categories":   ("extract_sql",           "sql_categories_count", 5),
    }

    for name, (task_id, xcom_key, min_count) in checks.items():
        count = ti.xcom_pull(task_ids=task_id, key=xcom_key) or 0
        ok    = count >= min_count
        results[name] = {"count": count, "ok": ok, "min_expected": min_count}

        if not ok and min_count > 0:
            issues.append(f"Source '{name}' : {count} enregistrements (minimum: {min_count})")

    logger.info("=" * 60)
    logger.info("RÉSUMÉ DU PIPELINE ETL")
    logger.info("=" * 60)
    total = 0
    for name, r in results.items():
        status = "" if r["ok"] else ""
        logger.info(f"  {status} {name:<25} {r['count']:>6} enregistrements")
        total += r["count"]
    logger.info(f"\n  Total : {total} enregistrements traités")
    logger.info("=" * 60)

    if issues:
        logger.warning("Problèmes détectés :")
        for issue in issues:
            logger.warning(f"  - {issue}")

    context["ti"].xcom_push(key="pipeline_summary", value=results)
    context["ti"].xcom_push(key="total_records",    value=total)
    return results



with DAG(
    dag_id="etl_pipeline_books",
    description="Pipeline ETL complet : Scraping + API + CSV + SQL → Bronze → Silver",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 2 * * *",   
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "books", "bronze", "silver"],
    doc_md="""
## Pipeline ETL Books

Pipeline d'ingestion de données livres depuis 3 sources :
- **books.toscrape.com** (scraping web)
- **Open Library API** (REST API publique)
- **CSV Google Drive** (fichier structuré)
- **PostgreSQL** (base de données auteurs/catégories)

### Architecture
`Sources → Extract → Bronze (MinIO/JSON) → Spark Transform → Silver (MinIO/Parquet)`
    """,
) as dag:

    start = EmptyOperator(task_id="start")

    extract_books_task = PythonOperator(
        task_id="extract_books",
        python_callable=task_extract_books,
    )

    extract_ol_task = PythonOperator(
        task_id="extract_open_library",
        python_callable=task_extract_open_library,
    )

    extract_csv_task = PythonOperator(
        task_id="extract_csv",
        python_callable=task_extract_csv,
    )

    extract_sql_task = PythonOperator(
        task_id="extract_sql",
        python_callable=task_extract_sql,
    )

    
    load_bronze_books_task = PythonOperator(
        task_id="load_bronze_books_toscrape",
        python_callable=task_load_bronze_books,
    )

    load_bronze_ol_task = PythonOperator(
        task_id="load_bronze_open_library",
        python_callable=task_load_bronze_open_library,
    )

    load_bronze_csv_task = PythonOperator(
        task_id="load_bronze_csv",
        python_callable=task_load_bronze_csv,
    )

    load_bronze_sql_task = PythonOperator(
        task_id="load_bronze_sql",
        python_callable=task_load_bronze_sql,
    )

    
    spark_books_task = PythonOperator(
        task_id="spark_transform_books",
        python_callable=task_spark_transform("books_toscrape", "bronze_books_path"),
    )

    spark_ol_task = PythonOperator(
        task_id="spark_transform_open_library",
        python_callable=task_spark_transform("open_library_api", "bronze_ol_path"),
    )

    spark_csv_task = PythonOperator(
        task_id="spark_transform_csv",
        python_callable=task_spark_transform("csv_google_drive", "bronze_csv_path"),
    )

    spark_sql_task = PythonOperator(
        task_id="spark_transform_sql",
        python_callable=task_spark_transform("sql_authors", "bronze_sql_paths"),
    )

    
    validate_task = PythonOperator(
        task_id="validate_pipeline",
        python_callable=task_validate_pipeline,
        trigger_rule="all_done",  
    )

    
    end = EmptyOperator(task_id="end")

    

    
    start >> [extract_books_task, extract_ol_task, extract_csv_task, extract_sql_task]

    
    extract_books_task >> load_bronze_books_task
    extract_ol_task    >> load_bronze_ol_task
    extract_csv_task   >> load_bronze_csv_task
    extract_sql_task   >> load_bronze_sql_task

   
    load_bronze_books_task >> spark_books_task
    load_bronze_ol_task    >> spark_ol_task
    load_bronze_csv_task   >> spark_csv_task
    load_bronze_sql_task   >> spark_sql_task

   
    [spark_books_task, spark_ol_task, spark_csv_task, spark_sql_task] >> validate_task
    validate_task >> end
