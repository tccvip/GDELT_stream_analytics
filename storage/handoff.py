"""B′ bootstrap-to-stream handoff record (data flow §6.1): the cutover contract, written once.

`handoff:<ledger_id>` (control table ``heads``, canonical role) records, for a COMPLETE bootstrap that wrote the
ledger's rows below W:
- the bootstrap id, W, the range start and the Silver/Gold namespaces the live path continues;
- the per-partition Kafka end offsets of the destination topics, taken **before** any slot ≥ W is published, so
  the stream starts after every earlier (legacy) message and before every live one;
- when it was recorded.

The record is create-only: an identical repeat returns it, any other content is refused. `stream_config` derives
the stream configuration from it (the starting offsets are part of the stream identity and of its checkpoint
binding). `storage.ledger.ingest` refuses to publish for a ledger that needs a handoff until the record exists.
"""
from storage.control import now

SCHEMA = 'bprime-handoff-v1'
PREFIX = 'handoff:'


class HandoffConflict(ValueError):
    """A handoff record exists with different content."""


def key(ledger_id):
    return PREFIX + ledger_id


def read(control, ledger_id):
    return control.get('heads', key(ledger_id))


def end_offsets(admin, topics, timeout=15):
    """{topic: {partition: end offset}} of every partition of ``topics`` (Kafka `latest`)."""
    from confluent_kafka import TopicPartition
    from confluent_kafka.admin import OffsetSpec
    metadata = admin.list_topics(timeout=timeout)
    result = {}
    for topic in sorted(topics):
        if topic not in metadata.topics or metadata.topics[topic].error is not None:
            raise ValueError(f'Handoff topic {topic} does not exist')
        parts = sorted(metadata.topics[topic].partitions)
        offsets = admin.list_offsets({TopicPartition(topic, p): OffsetSpec.latest() for p in parts})
        result[topic] = {str(tp.partition): future.result(timeout).offset for tp, future in offsets.items()}
    return result


def record(control, admin, *, bootstrap_id, topics):
    """Create (or return the identical) handoff record for a COMPLETE bootstrap with a ledger."""
    from storage.bootstrap import require_complete
    boot = require_complete(control, bootstrap_id)
    spec = boot['spec']
    if not spec.get('ledger_id'):
        raise ValueError('Bootstrap wrote no ledger rows: nothing to hand off')
    value = {'id': key(spec['ledger_id']), 'kind': 'bprime-handoff', 'schema': SCHEMA, 'ledger_id': spec['ledger_id'],
             'bootstrap_id': bootstrap_id, 'range_start': spec['start'], 'watermark': spec['watermark'],
             'silver_namespace': spec['silver_namespace'], 'gold_namespace': spec['gold_namespace'],
             'topics': sorted(topics)}
    with control.lock(value['id']):
        existing = read(control, spec['ledger_id'])
        if existing is not None:
            if {k: v for k, v in existing.items() if k not in ('starting_offsets', 'recorded_at')} != value:
                raise HandoffConflict(f"{value['id']} exists with different content")
            return existing    # offsets are fixed at the first record: later end offsets include live messages
        value.update(starting_offsets=end_offsets(admin, topics), recorded_at=now())
        control.put('heads', value['id'], value)
    return value


def stream_config(handoff, *, stream_id, bootstrap, **options):
    """`bprime-stream-v1` configuration of the live stream continuing the bootstrap's Silver namespace."""
    return {'schema': 'bprime-stream-v1', 'stream_id': stream_id, 'ledger_id': handoff['ledger_id'],
            'namespace': handoff['silver_namespace'], 'bootstrap': bootstrap, 'topics': handoff['topics'],
            'starting_offsets': handoff['starting_offsets'], **options}
