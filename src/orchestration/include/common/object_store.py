from typing import Optional, Set

from include.config.data_pipeline_config import DataPipelineConfig


class S3ObjectStore:
    """MinIO/S3 (docker compose cục bộ)."""

    def __init__(self, conn_id: str, bucket: str):
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from botocore.config import Config

        self.bucket = bucket
        self.hook = S3Hook(aws_conn_id=conn_id, config=Config(max_pool_connections=128))

    def check(self) -> None:
        self.hook.get_conn()

    def list_keys(self, prefix: str) -> Set[str]:
        paginator = self.hook.get_conn().get_paginator("list_objects_v2")
        keys: Set[str] = set()
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            keys.update(o["Key"] for o in page.get("Contents", []))
        return keys

    def read_bytes(self, key: str) -> bytes:
        return self.hook.get_key(key=key, bucket_name=self.bucket).get()["Body"].read()

    def read_text(self, key: str) -> Optional[str]:
        try:
            return self.hook.read_key(key=key, bucket_name=self.bucket)
        except Exception:
            return None

    def write_text(self, key: str, text: str) -> None:
        self.hook.load_string(string_data=text, key=key, bucket_name=self.bucket, replace=True)


class AdlsObjectStore:
    """ADLS Gen2 bằng Workload Identity (DefaultAzureCredential), không dùng account key."""

    def __init__(self, account_url: str, container: str):
        from azure.identity import DefaultAzureCredential
        from azure.storage.filedatalake import DataLakeServiceClient

        service = DataLakeServiceClient(account_url, credential=DefaultAzureCredential())
        self.fs = service.get_file_system_client(container)

    def check(self) -> None:
        self.fs.get_file_system_properties()

    def list_keys(self, prefix: str) -> Set[str]:
        from azure.core.exceptions import ResourceNotFoundError

        try:
            return {
                p.name
                for p in self.fs.get_paths(path=prefix, recursive=True)
                if not p.is_directory and (p.content_length or 0) > 0
            }
        except ResourceNotFoundError:  # chưa có dữ liệu giờ này
            return set()

    def read_bytes(self, key: str) -> bytes:
        return self.fs.get_file_client(key).download_file().readall()

    def read_text(self, key: str) -> Optional[str]:
        from azure.core.exceptions import ResourceNotFoundError

        try:
            return self.read_bytes(key).decode("utf-8")
        except ResourceNotFoundError:
            return None

    def write_text(self, key: str, text: str) -> None:
        self.fs.get_file_client(key).upload_data(text.encode("utf-8"), overwrite=True)


def make_store(config: DataPipelineConfig):
    if config.backend == "adls":
        return AdlsObjectStore(config.account_url, config.container_name)
    return S3ObjectStore(config.s3_conn_id, config.container_name)
