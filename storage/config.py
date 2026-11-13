"""Environment-only connection settings; secrets never appear in inspection output."""
from dataclasses import dataclass, field
import os
from pathlib import Path
import re


@dataclass(frozen=True)
class Settings:
    endpoint: str = 'http://127.0.0.1:8333'
    region: str = 'us-east-1'
    bronze_bucket: str = 'gdelt-bronze'
    warehouse: str = 's3://gdelt-curated/warehouse'
    scratch: str = '.local-data/m04-scratch'
    master: str = 'local[1]'
    namespace: str = 'silver'
    control_dsn: str = field(default='', repr=False)
    catalog_uri: str = 'jdbc:postgresql://127.0.0.1:5432/iceberg'
    catalog_user: str = 'm04_catalog'
    catalog_password: str = field(default='', repr=False)
    max_archive_bytes: int = 536870912

    @classmethod
    def environment(cls):
        mapping = {'endpoint': 'M04_S3_ENDPOINT', 'region': 'M04_S3_REGION',
                   'bronze_bucket': 'M04_BRONZE_BUCKET', 'warehouse': 'M04_WAREHOUSE',
                   'scratch': 'M04_SCRATCH', 'master': 'M04_SPARK_MASTER',
                   'namespace': 'M04_NAMESPACE', 'control_dsn': 'M04_CONTROL_DSN',
                   'catalog_uri': 'M04_CATALOG_URI', 'catalog_user': 'M04_CATALOG_USER',
                   'catalog_password': 'M04_CATALOG_PASSWORD'}
        return cls(**{k: os.environ[v] for k, v in mapping.items() if v in os.environ})

    def __post_init__(self):
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,47}', self.namespace):
            raise ValueError('Namespace must be a lowercase SQL identifier')
        if not self.warehouse.startswith('s3://'):
            raise ValueError('An S3 warehouse is required; no local fallback')

    def scratch_path(self):
        path = Path(self.scratch).resolve()
        path.mkdir(parents=True, exist_ok=True)
        return path
