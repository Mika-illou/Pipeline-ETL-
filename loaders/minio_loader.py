import io
import json
import logging
import os
from datetime import datetime
from typing import Any, Literal

logger = logging.getLogger(__name__)

Layer = Literal["bronze", "silver"]


class MinIOLoader:

    def __init__(self,
                 endpoint: str    = None,
                 access_key: str  = None,
                 secret_key: str  = None,
                 secure: bool     = False):

        self.endpoint   = (endpoint or os.getenv("MINIO_ENDPOINT", "minio:9000")
                           ).replace("http://", "").replace("https://", "")
        self.access_key = access_key or os.getenv("MINIO_ROOT_USER", "minioadmin")
        self.secret_key = secret_key or os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
        self.secure     = secure
        self._client    = None

    @property
    def client(self):
        if self._client is None:
            try:
                from minio import Minio
                self._client = Minio(
                    self.endpoint,
                    access_key=self.access_key,
                    secret_key=self.secret_key,
                    secure=self.secure
                )
                logger.info(f"Connecté à MinIO : {self.endpoint}")
            except ImportError:
                logger.error("SDK minio non installé : pip install minio")
                raise
        return self._client

    def ensure_bucket(self, bucket: str) -> None:
        """Crée le bucket s'il n'existe pas."""
        if not self.client.bucket_exists(bucket):
            self.client.make_bucket(bucket)
            logger.info(f"Bucket '{bucket}' créé")

    def _build_object_key(self, source: str, layer: Layer,
                          fmt: str, ts: datetime = None) -> str:

        ts  = ts or datetime.utcnow()
        pfx = ts.strftime(f"{source}/%Y/%m/%d/{source}_%Y%m%d_%H%M%S.{fmt}")
        return pfx

    def upload_json(self, data: list[dict], source: str,
                    bucket: str = "bronze", ts: datetime = None) -> str:
        
        self.ensure_bucket(bucket)

        key     = self._build_object_key(source, "bronze", "json", ts)
        payload = json.dumps(data, ensure_ascii=False, indent=2, default=str)
        data_bytes = payload.encode("utf-8")

        self.client.put_object(
            bucket_name=bucket,
            object_name=key,
            data=io.BytesIO(data_bytes),
            length=len(data_bytes),
            content_type="application/json"
        )

        logger.info(f"Uploadé → s3://{bucket}/{key} ({len(data_bytes):,} bytes, {len(data)} records)")
        return f"s3://{bucket}/{key}"

    def upload_parquet(self, data: list[dict], source: str,
                       bucket: str = "silver", ts: datetime = None) -> str:
        try:
            import pandas as pd
        except ImportError:
            logger.error("pandas non installé : pip install pandas")
            raise

        self.ensure_bucket(bucket)

        df      = pd.DataFrame(data)
        key     = self._build_object_key(source, "silver", "parquet", ts)
        buffer  = io.BytesIO()

        df.to_parquet(buffer, index=False, engine="pyarrow")
        buffer.seek(0)
        parquet_bytes = buffer.getvalue()

        self.client.put_object(
            bucket_name=bucket,
            object_name=key,
            data=io.BytesIO(parquet_bytes),
            length=len(parquet_bytes),
            content_type="application/octet-stream"
        )

        logger.info(f"Uploadé → s3://{bucket}/{key} ({len(parquet_bytes):,} bytes, {len(df)} rows)")
        return f"s3://{bucket}/{key}"

    def list_objects(self, bucket: str, prefix: str = "") -> list[str]:
        self.ensure_bucket(bucket)
        objects = self.client.list_objects(bucket, prefix=prefix, recursive=True)
        return [obj.object_name for obj in objects]

    def download_json(self, bucket: str, key: str) -> list[dict]:
        try:
            response = self.client.get_object(bucket, key)
            content  = json.loads(response.read().decode("utf-8"))
            return content if isinstance(content, list) else [content]
        except Exception as e:
            logger.error(f"Erreur téléchargement {bucket}/{key} : {e}")
            return []


def load_to_bronze(data: list[dict], source: str,
                   bucket: str = "bronze", **kwargs) -> str:
    loader = MinIOLoader(**kwargs)
    return loader.upload_json(data, source, bucket)


def load_to_silver(data: list[dict], source: str,
                   bucket: str = "silver", **kwargs) -> str:
    loader = MinIOLoader(**kwargs)
    return loader.upload_parquet(data, source, bucket)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")

    sample = [{"id": 1, "title": "Test Book", "price": 9.99, "source": "test"}]
    path   = load_to_bronze(sample, source="test",
                             endpoint="localhost:9000",
                             access_key="minioadmin",
                             secret_key="minioadmin123")
    print(f" Uploadé en Bronze : {path}")
