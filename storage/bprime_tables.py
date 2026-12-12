"""B′ Silver table contract shared by the historical bootstrap (M6) and the incremental stream (M3/M4).

One definition, used by both writers, so a namespace created by either path has the same layout (data flow §4):
- `observations`, `quarantine`: the `storage.silver.SCHEMA` columns;
- `events`, `mentions`, `gkg`: the same columns plus `status` and `source_occurrences` (canonical rows);
- every table partitioned by `days(observed_at)`, Iceberg format v2 with merge-on-read deletes/updates/merges.

`CREATE ... IF NOT EXISTS` only: an existing table is never altered here.
"""
from storage.silver import DATASETS, SCHEMA

MERGE_ON_READ = ("'format-version'='2', 'write.delete.mode'='merge-on-read', "
                 "'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read'")


def initialize_silver(spark, prefix):
    """Create the namespace `prefix` (e.g. `lake.<namespace>`) and its B′ Silver tables if absent."""
    spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {prefix}')
    for name in ('observations', 'quarantine'):
        spark.sql(f'''CREATE TABLE IF NOT EXISTS {prefix}.{name} ({SCHEMA}) USING iceberg
                       PARTITIONED BY (days(observed_at)) TBLPROPERTIES ({MERGE_ON_READ})''')
    for name in DATASETS:
        spark.sql(f'''CREATE TABLE IF NOT EXISTS {prefix}.{name} ({SCHEMA},
                      status STRING, source_occurrences BIGINT) USING iceberg
                      PARTITIONED BY (days(observed_at)) TBLPROPERTIES ({MERGE_ON_READ})''')
