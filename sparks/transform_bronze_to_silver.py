import argparse
import logging
import os
import sys
from datetime import datetime

logger = logging.getLogger(__name__)
PIPELINE_VERSION = "1.0.0"


def get_spark_session(app_name: str = "ETL_Bronze_to_Silver"):
    try:
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder
            .appName(app_name)
            .master(os.getenv("SPARK_MASTER_URL", "local[*]"))
            .config("spark.hadoop.fs.s3a.endpoint",   os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
            .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "minioadmin"))
            .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.jars.packages",
                    "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        return spark

    except ImportError:
        logger.error("PySpark non installé : pip install pyspark")
        raise


def transform_books_toscrape(df):
    """Transformations spécifiques aux données books.toscrape.com"""
    from pyspark.sql import functions as F
    from pyspark.sql.types import FloatType, IntegerType

    return (
        df
        .withColumn("price",  F.col("price").cast(FloatType()))
        .withColumn("rating", F.col("rating").cast(IntegerType()))
        
        .withColumn("title",        F.trim(F.col("title")))
        .withColumn("category",     F.trim(F.lower(F.col("category"))))
        .withColumn("availability", F.trim(F.col("availability")))
        
        .filter(F.col("title").isNotNull() & (F.col("title") != ""))
        .filter(F.col("price").isNotNull() & (F.col("price") > 0))
        
        .fillna({"category": "unknown", "description": "", "rating": 0})
        
        .withColumn("in_stock",
                    F.when(F.lower(F.col("availability")).contains("in stock"), True)
                    .otherwise(False))
    )


def transform_open_library(df):
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType

    return (
        df
        .withColumn("title",            F.trim(F.col("title")))
        .withColumn("authors",          F.trim(F.col("authors")))
        .withColumn("subject",          F.lower(F.trim(F.col("subject"))))
        .withColumn("first_publish_year", F.col("first_publish_year").cast(IntegerType()))
        .withColumn("edition_count",    F.col("edition_count").cast(IntegerType()))
        .fillna({"authors": "unknown", "first_publish_year": 0, "edition_count": 0})
        .filter(F.col("title").isNotNull() & (F.col("title") != ""))
    )


def transform_csv(df):
    """Transformations génériques pour le CSV (adapte selon les vraies colonnes)"""
    from pyspark.sql import functions as F

    string_cols = [f.name for f in df.schema.fields
                   if str(f.dataType) == "StringType()"]
    for col in string_cols:
        df = df.withColumn(col, F.trim(F.col(col)))

    return df.dropna(how="all")


def transform_sql(df):
    """Transformations pour les données SQL (authors, categories)"""
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType

    if "birth_year" in [f.name for f in df.schema.fields]:
        df = df.withColumn("birth_year", F.col("birth_year").cast(IntegerType()))

    return (
        df
        .fillna({"awards": "none", "bio": "", "nationality": "unknown"})
    )


TRANSFORM_MAP = {
    "books_toscrape":   transform_books_toscrape,
    "open_library_api": transform_open_library,
    "csv_google_drive": transform_csv,
    "sql_authors":      transform_sql,
    "sql_categories":   transform_sql,
}


def run_transformation(source: str, input_path: str, output_bucket: str = "silver"):
    """
    Pipeline de transformation Bronze → Silver.

    Args:
        source:        Identifiant de la source (ex: 'books_toscrape')
        input_path:    Chemin S3A du fichier Bronze JSON
        output_bucket: Bucket de destination Silver
    """
    spark = get_spark_session(f"ETL_{source}_bronze_to_silver")

    try:
        logger.info(f"Lecture Bronze : {input_path}")
        df = spark.read.json(input_path)
        initial_count = df.count()
        logger.info(f"  {initial_count} enregistrements lus")

        df = df.dropDuplicates()
        after_dedup = df.count()
        if after_dedup < initial_count:
            logger.info(f"  {initial_count - after_dedup} doublons supprimés")

        transform_fn = TRANSFORM_MAP.get(source)
        if transform_fn:
            logger.info(f"  Application transformation '{source}'")
            df = transform_fn(df)
        else:
            logger.warning(f"  Aucune transformation définie pour '{source}', passage direct")

        from pyspark.sql import functions as F
        df = (
            df
            .withColumn("ingestion_ts",       F.lit(datetime.utcnow().isoformat()))
            .withColumn("pipeline_version",   F.lit(PIPELINE_VERSION))
            .withColumn("source_system",      F.lit(source))
        )

        ts          = datetime.utcnow()
        output_path = (f"s3a://{output_bucket}/{source}/"
                       f"{ts.strftime('%Y/%m/%d')}/{source}_{ts.strftime('%H%M%S')}.parquet")

        logger.info(f"Écriture Silver : {output_path}")
        df.write.mode("overwrite").parquet(output_path)

        final_count = df.count()
        logger.info(f" Transformation terminée : {final_count} enregistrements dans Silver")
        return output_path

    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description="Transformation Bronze → Silver")
    parser.add_argument("--source",        required=True, help="Nom de la source de données")
    parser.add_argument("--input-path",    required=True, help="Chemin S3A du fichier Bronze")
    parser.add_argument("--output-bucket", default="silver", help="Bucket Silver de destination")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")

    output_path = run_transformation(
        source=args.source,
        input_path=args.input_path,
        output_bucket=args.output_bucket
    )
    print(f"Silver path : {output_path}")


if __name__ == "__main__":
    main()
