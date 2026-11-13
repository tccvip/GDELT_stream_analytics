"""Versioned deterministic JSON bytes. Hashes are external to the payload."""
import hashlib
import json
from ingestion.downloader.sources import Source


def serialize(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'),
                       allow_nan=False) + '\n').encode('utf-8')


def sha256(value):
    return hashlib.sha256(value).hexdigest()


def identity(*parts):
    return sha256(json.dumps(parts, ensure_ascii=False, separators=(',', ':'),
                            allow_nan=False).encode())


def file_version(metadata):
    source = Source(**metadata['source'])
    return identity('gdelt-file-version-v1', source.file_id, metadata['sha256'])


def verify_manifest(raw, digest, schema):
    if sha256(raw) != digest:
        raise ValueError('Manifest checksum mismatch')
    value = json.loads(raw)
    if value.get('manifest_schema_version') != schema or serialize(value) != raw:
        raise ValueError('Unsupported or noncanonical manifest encoding')
    return value
