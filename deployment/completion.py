"""C4 serialized completion and publication for one domain (composes existing M06 and M07 gates).

Serving for a domain epoch is authorized only when its complete final scope agrees across
the query head, Silver head, scope, Gold head and the accepted Gold operation, with no
running owner, pending dirty work or unfinished repair (`gate`). Only the domain's latest
epoch may serve, so an older epoch can never cut the scope back. Domain epoch states:
PREPARED → AUTHORIZING (gate passed) → ACTIVE (M07 publish succeeded) → COMPLETE
(verification passed). A retried step re-checks the same gate; M07 itself reconciles
authorized/active releases and keeps one sequence per Gold namespace.
"""
import json
from pathlib import Path

from storage.local import atomic_json, locked, now

ORDER = ('PREPARED', 'AUTHORIZING', 'ACTIVE', 'COMPLETE')


def gate(control, contract):
    """Return the agreed final-scope facts or raise ValueError listing every disagreement."""
    key, versions = contract['query_epoch'], sorted(contract['publications'])
    ends, silver, gold_ns = sorted(contract['ends']), contract['silver_namespace'], contract['gold_namespace']
    head = lambda i: control.get('heads', i)
    query, silver_head = head('m06:query:' + key), head(silver)
    scope, gold = head('m06:scope:' + gold_ns), head('gold:' + gold_ns)
    problems = []
    if not query or sorted(query.get('complete_versions', [])) != versions:
        problems.append('not every frozen source version is complete')
    if not silver_head or sorted(silver_head.get('source_versions', [])) != versions or \
            sorted(silver_head.get('complete_source_versions', [])) != versions:
        problems.append('Silver head does not hold exactly the frozen population')
    if not scope or sorted(scope.get('ends', [])) != ends:
        problems.append('scope endpoints differ from the contract endpoints')
    if not gold or not scope or gold.get('generation_id') != scope.get('generation_id'):
        problems.append('Gold head is not the final scope generation')
    op = control.get('operations', gold['operation_id']) if gold else None
    plan = (op or {}).get('plan', {})
    if not op or op.get('state') != 'COMPLETE' or op.get('generation_state') != 'ACCEPTED':
        problems.append('final Gold generation is not accepted')
    elif plan.get('silver_head') != silver or sorted(plan.get('ends', [])) != ends or sorted(plan.get('source_versions', [])) != versions:
        problems.append('accepted Gold does not pin this epoch\'s Silver head, endpoints and versions')
    owner = control.get('owners', 'canonical')
    if owner and owner.get('state') == 'RUNNING':
        problems.append('canonical owner is RUNNING')
    if any(d.get('query_epoch') == key and d.get('state', 'COMPLETE') != 'COMPLETE' for d in control.rows('dirty')):
        problems.append('pending dirty work for this epoch')
    if gold and any(r.get('gold_head') == gold['id'] and r.get('state') != 'COMPLETE' for r in control.rows('repairs')):
        problems.append('unfinished repair on the Gold head')
    if problems:
        raise ValueError('Incomplete final scope: ' + '; '.join(problems))
    return {'query_epoch': key, 'generation_id': gold['generation_id'], 'operation_id': gold['operation_id'],
            'silver_namespace': silver, 'gold_namespace': gold_ns, 'ends': ends, 'source_versions': len(versions)}


def domain_of(work):
    """(domain record path, epoch key) for a domain epoch root, or None for the legacy layout."""
    work = Path(work)
    if work.parent.name != 'epochs' or not (work / 'epoch.json').is_file():
        return None
    epoch = json.loads((work / 'epoch.json').read_text())
    return work.parent.parent / 'domains' / (epoch['domain'] + '.json'), epoch['key']


def advance(work, state, evidence=None, *, allowed_from):
    """Move the domain epoch to `state`; it must be the domain's latest epoch and in `allowed_from` (or already there)."""
    found = domain_of(work)
    if found is None:
        return None
    path, key = found
    with locked(path.parent):
        domain = json.loads(path.read_text())
        latest = domain['epochs'][-1]
        if latest['key'] != key:
            raise ValueError('Implicit scope cutover refused: epoch ' + key + ' is not the domain\'s latest epoch')
        if latest['state'] != state and latest['state'] not in allowed_from:
            raise ValueError(f"Epoch {key} is {latest['state']}; expected one of {allowed_from}")
        if latest['state'] != state:
            latest.setdefault('history', []).append({'from': latest['state'], 'to': state, 'at': now()})
        latest.update(state=state, updated_at=now())
        if evidence:
            latest.setdefault('evidence', {}).update(evidence)
        atomic_json(path, domain)
        return latest


def authorize(work, control):
    """Before M07 publish: the final-scope gate must pass and the epoch must be the latest PREPARED/AUTHORIZING/ACTIVE."""
    contract = json.loads((Path(work) / 'contract.json').read_text())
    facts = gate(control, contract)
    found = domain_of(work)
    current = json.loads(found[0].read_text())['epochs'][-1]['state'] if found else None
    if current in ('AUTHORIZING', 'ACTIVE', 'COMPLETE'):
        advance(work, current, {'gate_rechecked_at': now()}, allowed_from=())  # retry: re-check, never regress
    else:
        advance(work, 'AUTHORIZING', {'gate': facts}, allowed_from=('PREPARED',))
    return facts


def published(work):
    """After a successful M07 publish: record the active publication for the domain epoch."""
    records = [json.loads(p.read_text()) for p in sorted((Path(work) / 'serving').glob('*.json')) if not p.name.startswith('failure-')]
    passed = [r for r in records if r.get('result') == 'PASS']
    if not passed:
        raise ValueError('No successful serving record for this epoch')
    latest = max(passed, key=lambda r: r['finished_at'])
    return advance(work, 'ACTIVE', {'publication_id': latest['publication_id'], 'activation_sequence': latest['activation']['sequence']},
                   allowed_from=('AUTHORIZING',))


def verified(work):
    """After a passing first verification: the domain epoch is COMPLETE (a successor may now be admitted)."""
    import hashlib
    result = Path(work) / 'verification' / 'verification-result.json'
    if json.loads(result.read_text()).get('result') != 'PASS':
        raise ValueError('Verification did not pass')
    return advance(work, 'COMPLETE', {'verification_result_sha256': hashlib.sha256(result.read_bytes()).hexdigest()},
                   allowed_from=('ACTIVE',))
