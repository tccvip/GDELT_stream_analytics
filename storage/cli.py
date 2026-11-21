"""Application commands only: no service start/stop or Docker invocation."""
import argparse
from dataclasses import replace
import json
import re

from storage.config import Settings
from storage.control import Control, TABLES
from storage.objects import Objects
from storage.bronze.remote import Bronze
from storage.manifests import artifact, serialize


def _fields(value, *names):
    return {name: value[name] for name in names if name in value}


def _snapshots(vector):
    return {table: _fields(receipt, 'snapshot_id', 'table_uuid')
            for table, receipt in vector.items()}


def _inspect_summary(table, row):
    """Presentation only: do not infer readiness or alter persisted records."""
    result = _fields(row, 'id', 'kind', 'state', 'generation_state', 'error')
    if table == 'sources':
        result.update(_fields(row.get('source', {}), 'dataset', 'feed', 'slot'))
        result.update(_fields(row, 'object_uri', 'selected_by_resolution'))
        if 'manifest_ref' in row:
            result['manifest_uri'] = row['manifest_ref'].get('uri')
        if 'quality' in row:
            quality = row['quality']
            result['quality'] = (_fields(quality, 'accepted', 'rejected', 'total', 'status')
                                 if isinstance(quality, dict) else quality)
    elif table == 'batches':
        result.update(_fields(row.get('bound', {}), 'artifact_digest', 'versions', 'selection_id'))
        if 'manifest_ref' in row:
            result['manifest_uri'] = row['manifest_ref'].get('uri')
    elif table == 'publications':
        result.update(_fields(row, 'source_version', 'cursor', 'in_flight', 'unresolved',
                              'valid_empty', 'quality', 'first_offsets', 'barriers'))
        result.update(_fields(row.get('bound', {}), 'counts'))
        result.update(_fields(row, 'destination'))
        result['attempt_count'] = len(row.get('attempts', []))
        if row.get('attempts'):
            result['last_attempt'] = _fields(row['attempts'][-1], 'id', 'state', 'cursor',
                                             'started_at', 'completed_at', 'error')
        errors = sorted({receipt['error'] for receipt in row.get('last_receipts', [])
                         if receipt.get('error')})
        if errors:
            result['delivery_errors'] = errors
    elif table in ('operations', 'heads'):
        result.update(_fields(row, 'batch_id', 'namespace', 'operation_id', 'active_step',
                              'counts', 'canonical_counts', 'input_changed', 'completed_at'))
        vector = 'receipts' if table == 'operations' else 'snapshot_vector'
        if vector in row:
            result[vector] = _snapshots(row[vector])
    elif table == 'owners':
        result.update(_fields(row, 'token', 'epoch', 'started_at', 'finished_at', 'released_at'))
    elif table == 'dirty':
        result.update(_fields(row, 'kind', 'scope', 'batch_id', 'requires_rebuild',
                              'selected_version', 'reason', 'resolved_by'))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description='M04 durable Bronze / canonical Silver')
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('init-control')
    inspect = sub.add_parser('inspect', description=(
        'Read PostgreSQL control records without changing state. Default: concise JSON '
        'summaries; --json preserves complete records for scripts; --verbose formats '
        'complete records for reading. Inspection does not verify external services.'))
    inspect.add_argument('table', choices=TABLES)
    output = inspect.add_mutually_exclusive_group()
    output.add_argument('--json', action='store_true', help='Complete records in original compact JSON format')
    output.add_argument('--verbose', action='store_true', help='Complete records in indented JSON format')
    promote = sub.add_parser('promote')
    promote.add_argument('--root', default='.local-data')
    promote.add_argument('--version')
    freeze = sub.add_parser('freeze')
    freeze.add_argument('batch_id')
    freeze.add_argument('--versions', nargs='+', required=True)
    publish = sub.add_parser('publish')
    publish.add_argument('version')
    publish.add_argument('--epoch', required=True)
    publish.add_argument('--bootstrap-servers', default='localhost:9092')
    publish.add_argument('--topic-prefix', default='gdelt')
    publish.add_argument('--rate', type=float, default=0)
    for name in ('ingest', 'rebuild'):
        p = sub.add_parser(name)
        p.add_argument('batch_id')
        p.add_argument('--operation-id')
        if name == 'rebuild':
            p.add_argument('--candidate-namespace', required=True)
    activate = sub.add_parser('activate-rebuild')
    activate.add_argument('candidate_namespace')
    activate.add_argument('--expected-operation', required=True)
    release = sub.add_parser('release-owner')
    release.add_argument('key')
    release.add_argument('token')
    release.add_argument('--previous-owner-stopped', action='store_true', required=True)
    resolve = sub.add_parser('resolve-source')
    resolve.add_argument('version')
    resolve.add_argument('--reason', required=True)
    gold = sub.add_parser('gold', help='Compute and accept bounded Gold windows/baselines from pinned Silver')
    gold.add_argument('--ends', nargs='+', required=True, help='Quarter-hour-aligned ISO timestamps with UTC offset')
    gold.add_argument('--as-of', required=True, help='Explicit information-availability clock with UTC offset')
    gold.add_argument('--silver-head', help='Completed Silver head; default M04_NAMESPACE')
    gold.add_argument('--gold-namespace', default='gold')
    show_gold = sub.add_parser('inspect-gold', help='Read one accepted Gold manifest and its pinned table results')
    show_gold.add_argument('--gold-namespace', default='gold')
    show_gold.add_argument('--limit', type=int, default=10, help='Preview rows per table (0: counts only)')
    args = parser.parse_args(argv)
    control_role = None
    if args.command in ('ingest', 'rebuild', 'activate-rebuild', 'resolve-source', 'gold', 'inspect-gold'):
        control_role = 'CANONICAL'
    elif args.command in ('promote', 'freeze', 'publish'):
        control_role = 'INGESTION'
    elif args.command == 'release-owner':
        control_role = 'CANONICAL' if args.key == 'canonical' else 'INGESTION'
    settings = Settings.environment(control_role=control_role)
    ctl = Control(settings.control_dsn)
    try:
        if args.command == 'init-control':
            ctl.initialize()
            result = {'state': 'initialized'}
        elif args.command == 'inspect':
            result = ctl.rows(args.table)
        elif args.command == 'release-owner':
            ctl.release_owner(args.key, args.token, args.previous_owner_stopped)
            result = {'state': 'STOPPED', 'key': args.key}
        else:
            bronze = Bronze(settings, Objects(settings, role='BRONZE'), ctl)
            if args.command == 'promote':
                from storage.bronze.local import registrations
                from ingestion.config import resolve_paths
                from ingestion.downloader.sources import Source
                from storage.manifests import file_version
                paths = resolve_paths(args.root)
                result = []
                for metadata in registrations(paths):
                    if args.version and file_version(metadata) != args.version:
                        continue
                    source = Source(**metadata['source'])
                    result.append(bronze.promote(metadata, paths.bronze / source.key / metadata['archive']))
                if not result:
                    raise ValueError('No matching Phase 1 registrations')
            elif args.command == 'freeze':
                if not re.fullmatch(r'[a-zA-Z0-9_-]{1,100}', args.batch_id):
                    raise ValueError('Batch ID must be alphanumeric, underscore or hyphen')
                result = bronze.freeze(args.batch_id, args.versions, *artifact())
            elif args.command == 'resolve-source':
                bronze.resolve(args.version, args.reason)
                result = {'selected': args.version, 'requires_isolated_rebuild': True}
            elif args.command == 'publish':
                from ingestion.publisher import KafkaPublisher, KafkaSettings
                from storage.publication import publish as durable_publish
                publisher = KafkaPublisher(KafkaSettings(bootstrap_servers=args.bootstrap_servers,
                                                         topic_prefix=args.topic_prefix))
                try:
                    result = durable_publish(bronze, args.version, publisher, args.epoch, rate=args.rate)
                finally:
                    publisher.close()
            elif args.command == 'activate-rebuild':
                from storage.silver import activate_rebuild
                result = activate_rebuild(ctl, bronze, args.candidate_namespace, args.expected_operation)
            elif args.command in ('gold', 'inspect-gold'):
                from storage.gold import Gold
                from storage.spark import session
                if args.command == 'inspect-gold' and args.limit < 0:
                    parser.error('--limit must be nonnegative')
                spark = session(settings)
                try:
                    engine = Gold(settings, bronze, spark, args.gold_namespace)
                    if args.command == 'gold':
                        record = engine.run(args.ends, args.as_of, args.silver_head)
                        result = {key: record[key] for key in ('id', 'state', 'generation_state', 'counts', 'manifest_ref')}
                    else:
                        manifest, frames = engine.read()
                        result = {'generation_id': manifest['generation_id'], 'tables': {}}
                        for name, frame in frames.items():
                            result['tables'][name] = {
                                'table': manifest['outputs'][name]['table_identifier'],
                                'count': frame.count(),
                                'rows': [json.loads(row) for row in frame.orderBy('window_end', 'width_minutes', 'dimension_kind', 'dimension').limit(args.limit).toJSON().collect()]}
                finally:
                    spark.stop()
            else:
                from storage.spark import session
                from storage.silver import Silver
                if args.command == 'rebuild':
                    if args.candidate_namespace == settings.namespace:
                        raise ValueError('Rebuild requires isolated namespace')
                    settings = replace(settings, namespace=args.candidate_namespace)
                spark = session(settings)
                try:
                    result = Silver(settings, bronze, spark).ingest(args.batch_id, args.operation_id)
                finally:
                    spark.stop()
        if args.command == 'inspect' and not args.json:
            if not args.verbose:
                result = [_inspect_summary(args.table, row) for row in result]
            print(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False))
        else:
            print(serialize(result).decode(), end='')
    finally:
        ctl.close()


if __name__ == '__main__':
    main()
