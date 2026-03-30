
import os
from dataclasses import dataclass


@dataclass
class MinIOConfig:
    endpoint: str   = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    access_key: str = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key: str = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
    bucket_bronze: str = os.getenv("MINIO_BUCKET_BRONZE", "bronze")
    bucket_silver: str = os.getenv("MINIO_BUCKET_SILVER", "silver")
    secure: bool    = False  


@dataclass
class PostgresConfig:
    host: str     = os.getenv("POSTGRES_HOST", "postgres")
    port: int     = int(os.getenv("POSTGRES_PORT", "5432"))
    user: str     = os.getenv("POSTGRES_USER", "airflow")
    password: str = os.getenv("POSTGRES_PASSWORD", "airflow_secret_2024")
    db: str       = os.getenv("POSTGRES_DB", "source_data")

    @property
    def url(self) -> str:
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.db}"


@dataclass
class SparkConfig:
    master_url: str  = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    app_name: str    = "ETL_Pipeline"
    executor_memory: str = "1g"
    driver_memory: str   = "512m"


@dataclass
class SourcesConfig:
    books_url: str     = os.getenv("BOOKS_SCRAPE_URL", "https://books.toscrape.com/")
    open_library_url: str = os.getenv("OPEN_LIBRARY_API_URL", "https://openlibrary.org")
    csv_source_url: str   = os.getenv("CSV_SOURCE_URL", "")
    scraping_delay: float = float(os.getenv("SCRAPING_DELAY", "1.0"))  
    max_pages: int         = int(os.getenv("MAX_PAGES", "5"))             


# Instances globales importables directement
minio_cfg    = MinIOConfig()
postgres_cfg = PostgresConfig()
spark_cfg    = SparkConfig()
sources_cfg  = SourcesConfig()
