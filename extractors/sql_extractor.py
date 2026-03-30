import logging
from typing import Optional

logger = logging.getLogger(__name__)


def _get_connection(host: str, port: int, user: str, password: str, db: str):
    try:
        import psycopg2
        conn = psycopg2.connect(
            host=host, port=port, user=user, password=password, dbname=db
        )
        return conn
    except ImportError:
        logger.error("psycopg2 non installé. Lancer : pip install psycopg2-binary")
        raise
    except Exception as e:
        logger.error(f"Connexion PostgreSQL échouée ({host}:{port}/{db}) : {e}")
        raise


def extract_authors(host: str = "postgres", port: int = 5432,
                    user: str = "airflow", password: str = "airflow_secret_2024",
                    db: str = "source_data") -> list[dict]:
    query = """
        SELECT
            id,
            name,
            birth_year,
            nationality,
            genre,
            awards,
            bio,
            created_at::text AS created_at
        FROM authors
        ORDER BY name
    """
    return _run_query(query, host, port, user, password, db, source_name="sql_authors")


def extract_categories(host: str = "postgres", port: int = 5432,
                       user: str = "airflow", password: str = "airflow_secret_2024",
                       db: str = "source_data") -> list[dict]:
    query = """
        SELECT
            id,
            name,
            description,
            parent_id
        FROM categories
        ORDER BY name
    """
    return _run_query(query, host, port, user, password, db, source_name="sql_categories")


def _run_query(query: str, host: str, port: int, user: str,
               password: str, db: str, source_name: str) -> list[dict]:
    try:
        conn   = _get_connection(host, port, user, password, db)
        cursor = conn.cursor()
        cursor.execute(query)

        columns = [desc[0] for desc in cursor.description]
        rows    = cursor.fetchall()

        records = []
        for row in rows:
            record = dict(zip(columns, row))
            record["source"] = source_name
            records.append(record)

        cursor.close()
        conn.close()

        logger.info(f"SQL [{source_name}] : {len(records)} enregistrements extraits")
        return records

    except Exception as e:
        logger.error(f"Erreur extraction SQL [{source_name}] : {e}")
        return []


def extract_all_sql(**kwargs) -> dict:
    return {
        "authors":    extract_authors(**kwargs),
        "categories": extract_categories(**kwargs),
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    import os

    result = extract_all_sql(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=os.getenv("POSTGRES_PASSWORD", "airflow_secret_2024"),
        db="source_data"
    )
    for table, records in result.items():
        print(f"\n Table '{table}' : {len(records)} enregistrements")
        if records:
            print("Exemple :", records[0])
