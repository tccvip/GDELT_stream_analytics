"""B′ controlled-rate Bronze replay feeder (Step 3, 2026-12-14).

Replays archived Bronze into the live path after a handoff: for each quarter slot of [from, to) (all ≥ W), in slot
order, every expected source of a terminal coverage selection is either published from its registered Bronze
version (`storage.ledger.publish_registered`: no download, no local archive) or recorded MISSING upstream. Near
real time is simulated by replay (owner decision, 2026-12-12); nothing waits for live GDELT.

Rate: ``slots_per_minute`` paces slot starts on a wall-clock schedule (slot k starts no earlier than k / rate
minutes after the first); ``None`` publishes as fast as possible. A slot that takes longer than its interval starts
the next one at once (the schedule never compresses to catch up).

Every guard of the ingest path applies: the handoff gate (`require_handoff`), the version conflict refusal, the
HISTORICAL_COMMITTED early return, idempotent ACQUIRED, resumable publication and the immutable marker. A rerun
over the same range therefore re-sends nothing that is already PUBLISHED or CONSUMED.

Measurement (one JSON line per slot): start and end, seconds, sources published and missing, compressed bytes from
the manifests, published records, and the topic end offsets after the slot.
"""
from datetime import timedelta
import json
from pathlib import Path
import time

from storage.control import now

BOUND = ('REGISTERED', 'EMPTY')
EXPECTED = [(d, f) for d in ('events', 'mentions', 'gkg') for f in ('main', 'translingual')]


def plan(selection_slots, start, end):
    """[(slot, [(dataset, feed, 'publish', version) | (dataset, feed, 'missing', None)])] for [start, end) in order.

    The selection must be terminal for the range: every expected source bound to a registered version or recorded
    MISSING. Anything else (absent, REJECTED, unbound) is refused before any publication."""
    from storage.gold import utc
    start, end = utc(start), utc(end)
    rows = {(r['source']['dataset'], r['source']['feed'], r['source']['slot']): r for r in selection_slots}
    result, problems = [], []
    slot = start
    while slot < end:
        stamp = slot.strftime('%Y%m%d%H%M%S')
        items = []
        for dataset, feed in EXPECTED:
            row = rows.get((dataset, feed, stamp))
            binding = (row or {}).get('binding')
            if row and binding and row['acquisition'] in BOUND:
                items.append((dataset, feed, 'publish', binding['source_version']))
            elif row and row['acquisition'] == 'MISSING':
                items.append((dataset, feed, 'missing', None))
            else:
                problems.append(f'{dataset}/{feed}/{stamp}: {(row or {}).get("acquisition", "absent")}')
        result.append((stamp, items))
        slot += timedelta(minutes=15)
    if problems:
        raise ValueError('Replay selection is not terminal for the range: ' + ', '.join(problems[:6]))
    return result


def feed(slots, *, bronze, ledger, publisher, epoch, end_offsets, out, slots_per_minute=None,
         fault=lambda point: None, clock=time.monotonic, sleep=time.sleep):
    """Publish ``slots`` (from `plan`) at the requested rate; append one measurement line per slot to ``out``."""
    from storage.ledger import publish_registered
    out = Path(out)
    interval = 60.0 / slots_per_minute if slots_per_minute else 0.0
    first = clock()
    summary = {'slots': 0, 'published': 0, 'missing': 0, 'bytes': 0, 'records': 0}
    for k, (stamp, items) in enumerate(slots):
        due = first + k * interval
        if clock() < due:
            sleep(due - clock())
        began, started_at = clock(), now()
        line = {'slot': stamp, 'started_at': started_at, 'published': 0, 'missing': 0, 'bytes': 0, 'records': 0,
                'versions': []}
        for dataset, feed_name, action, version in items:
            if action == 'missing':
                ledger.missing(dataset, feed_name, stamp, {'kind': 'replay-selection-missing'})
                line['missing'] += 1
                continue
            row = publish_registered(bronze, ledger, publisher, epoch, version, fault=fault, require_handoff=True)
            manifest = bronze.registered(version)
            line['published'] += 1
            line['versions'].append(version)
            line['bytes'] += int(manifest['compressed_size_bytes'])
            marker = (row or {}).get('marker') or {}
            line['records'] += int(marker.get('expected_records', 0))
        line.update(finished_at=now(), seconds=round(clock() - began, 3), end_offsets=end_offsets())
        with out.open('a') as handle:
            handle.write(json.dumps(line) + '\n')
        summary['slots'] += 1
        for key in ('published', 'missing', 'bytes', 'records'):
            summary[key] += line[key]
        fault('SLOT_PUBLISHED')
    summary['seconds'] = round(clock() - first, 3)
    return summary


def main(argv=None):
    """CLI: python -m processing.streaming.replay_feeder LEDGER_ID SELECTION FROM TO OUT [--rate N] [--epoch E]."""
    import argparse
    from confluent_kafka.admin import AdminClient
    from ingestion.publisher.kafka import KafkaPublisher, KafkaSettings
    from ingestion.publisher.security import client_config
    from storage.bronze.remote import Bronze
    from storage.config import Settings
    from storage.control import Control
    from storage.coverage import Coverage
    from storage.handoff import end_offsets, read
    from storage.ledger import Ledger
    from storage.objects import Objects
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ('ledger_id', 'selection', 'start', 'end', 'out'):
        parser.add_argument(name)
    parser.add_argument('--rate', type=float, help='slots per minute (default: as fast as possible)')
    parser.add_argument('--epoch', required=True, help='publication destination epoch')
    parser.add_argument('--bootstrap', default='localhost:9092')
    a = parser.parse_args(argv)
    ingestion = Settings.environment('INGESTION')
    control = Control(ingestion.control_dsn)
    handoff = read(control, a.ledger_id)
    if handoff is None:
        raise SystemExit('No handoff record for ledger ' + a.ledger_id)
    prefix = {t.rsplit('.', 1)[0] for t in handoff['topics']}
    if len(prefix) != 1:
        raise SystemExit('Handoff topics do not share one prefix')
    admin = AdminClient(client_config(a.bootstrap))
    publisher = KafkaPublisher(KafkaSettings(bootstrap_servers=a.bootstrap, topic_prefix=prefix.pop()))
    try:
        slots = plan(Coverage(control).snapshot(a.selection)['slots'], a.start, a.end)
        summary = feed(slots, bronze=Bronze(ingestion, Objects(ingestion, role='BRONZE'), control),
                       ledger=Ledger(control, a.ledger_id), publisher=publisher, epoch=a.epoch,
                       end_offsets=lambda: end_offsets(admin, handoff['topics']), out=a.out, slots_per_minute=a.rate)
        print(json.dumps(summary))
    finally:
        publisher.close()
        control.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
