"""Application commands only: no service start/stop or Docker invocation."""
import argparse
from dataclasses import replace
import re

from storage.config import Settings
from storage.control import Control, TABLES
from storage.objects import Objects
from storage.bronze.remote import Bronze
from storage.manifests import artifact, serialize


def main(argv=None):
    parser = argparse.ArgumentParser(description='M04 durable Bronze / canonical Silver')
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('init-control')
    inspect = sub.add_parser('inspect')
    inspect.add_argument('table', choices=TABLES)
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
    args = parser.parse_args(argv)
    control_role = None
    if args.command in ('ingest', 'rebuild', 'activate-rebuild', 'resolve-source'):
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
            bronze = Bronze(settings, Objects(settings), ctl)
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
        print(serialize(result).decode(), end='')
    finally:
        ctl.close()


if __name__ == '__main__':
    main()
