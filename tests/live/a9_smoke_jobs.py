"""Render the attempt-9 application-level GCS smoke Jobs (deployment/live_checks/gcs_smoke.py) for GKE.

Derived from the rendered `ingestion` (writer, KSA gdelt-ingestion) and `probe` (reader, KSA gdelt-driver)
Job templates: same image, labels, service account, automountServiceAccountToken=false, security contexts,
node selector and environment.

Differences from those templates:
- The command is replaced by the smoke module.
- Only the `gdelt-config` ConfigMap and the `private` emptyDir are kept. All credential Secrets, the trust
  Secret and the epoch PVC are dropped, so the smoke test can use nothing but Workload Identity.
- A `/scratch` emptyDir is added for the bounded download.
- Resources are small.

Output: a kubectl List with the rendered gdelt-config ConfigMap and one Job. Applies nothing.
  python tests/live/a9_smoke_jobs.py --config A9.json writer --run RUN
  python tests/live/a9_smoke_jobs.py --config A9.json reader --uri URI --sha256 S --size N
"""
import argparse
import copy
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from deployment.kubernetes import render  # noqa: E402
from deployment.settings import validate  # noqa: E402

TEMPLATES = {'writer': 'ingestion', 'reader': 'probe'}
KEEP_VOLUMES = ('gdelt-config', 'private')


def smoke_job(c, role, args):
    if not c.get('bronze_store'):
        raise ValueError('The smoke Jobs need an attempt-9 configuration with bronze_store')
    r = render(c)
    job = copy.deepcopy(r['jobs'][TEMPLATES[role]])
    job['metadata']['name'] = f'gdelt-smoke-{role}'
    job['metadata'].pop('annotations', None)
    job['spec']['backoffLimit'] = 0
    pod = job['spec']['template']['spec']
    pod['volumes'] = [v for v in pod['volumes'] if v['name'] in KEEP_VOLUMES] + [{'name': 'scratch', 'emptyDir': {'sizeLimit': '64Mi'}}]
    container = pod['containers'][0]
    container['command'] = ['python', '-m', 'deployment.live_checks.gcs_smoke', role, '--scratch', '/scratch', *args]
    container.pop('args', None)
    container['volumeMounts'] = [m for m in container['volumeMounts'] if m['name'] in KEEP_VOLUMES] + [{'name': 'scratch', 'mountPath': '/scratch'}]
    container['resources'] = {'requests': {'cpu': '250m', 'memory': '512Mi'}, 'limits': {'cpu': '1', 'memory': '1Gi'}}
    config = next(i for i in r['foundation']['items'] if i['kind'] == 'ConfigMap' and i['metadata']['name'] == 'gdelt-config')
    return [copy.deepcopy(config), job]


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument('--config', required=True)
    p.add_argument('role', choices=tuple(TEMPLATES))
    p.add_argument('--run')
    p.add_argument('--uri')
    p.add_argument('--sha256')
    p.add_argument('--size')
    a = p.parse_args(argv)
    c = json.loads(Path(a.config).read_text())
    validate(c)
    if a.role == 'writer':
        args = ['--run', a.run] if a.run else []
    else:
        if not (a.uri and a.sha256 and a.size):
            p.error('reader needs --uri, --sha256 and --size from the writer output')
        args = ['--uri', a.uri, '--sha256', a.sha256, '--size', a.size]
    print(json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': smoke_job(c, a.role, args)}, indent=1, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
