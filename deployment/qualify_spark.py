"""Local Spark Standalone qualification of the application image. Preparation never invokes Docker.

Runs the rendered master and two worker roles (`deployment.node spark-master|spark-worker`)
from one already-built application image, with the deployment's authenticated, encrypted
RPC settings and service-name aliases. Then:
- runs the existing multi-host probe (`deployment.node probe`, min_hosts=2);
- reads executor placement from the real Spark master/worker JSON pages;
- checks that a driver with a wrong Spark secret is refused.
Containers on one host are distinct hostnames, NOT distinct nodes: this qualifies launch,
configuration and RPC security locally; multi-node placement remains a cluster gate.
"""
import argparse
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import shlex
import sys
import uuid

from .kubernetes import render
from .package import ROOT,head_revision,require_clean_source,write_json
from .qualify_storage import configmap,configuration,owner_only,private,token

SCHEMA='gdelt-a1-spark-v1'
DEVIATIONS={'spark.driver.memory':'1g instead of rendered 3g','spark.executor.memory':'1g instead of rendered 3g',
            'hosts':'master, two workers and drivers are containers on one host (distinct hostnames, not nodes)'}


def prepare(output,*,root=ROOT,expected_revision=None,artifact=None):
    """Inputs for one run against an existing application image built from the committed HEAD."""
    output=Path(output).resolve()
    if any(x in str(output) for x in (',','\n','\r',' ')):raise ValueError('Use a path without commas, spaces or newlines')
    root=Path(root).resolve();revision=head_revision(root)
    require_clean_source(root,revision)
    if expected_revision and expected_revision!=revision:raise ValueError('Expected revision is not the clean committed HEAD')
    if not artifact:raise ValueError('Pass the processing artifact recorded for the image (from the storage kit result)')
    output.mkdir(parents=True,mode=0o700,exist_ok=False)
    key=uuid.uuid4().hex[:12];run='gdelt-a1k-'+key
    c=configuration(run,artifact);resources=render(c)['foundation']['items']
    domain=f'{run}.svc.{c["cluster_dns"]}'
    public=output/'fixture/public';(public/'config').mkdir(parents=True,mode=0o750)
    spark=json.loads(configmap(resources,'gdelt-config')['spark.json'])
    spark.update({'spark.driver.memory':'1g','spark.executor.memory':'1g'})
    (public/'config/spark.json').write_text(json.dumps(spark,sort_keys=True))
    (public/'config/deployment.json').write_text(configmap(resources,'gdelt-config')['deployment.json'])
    secret=output/'fixture/secrets';owner_only(secret)
    private(secret/'good/auth-secret',token(48));private(secret/'bad/auth-secret',token(48))
    plan={'schema':SCHEMA,'run_id':run,'expected_revision':revision,'application_artifact':artifact,
          'aliases':{'master':'spark-master.'+domain,'driver':'spark-driver.'+domain},
          'rendered_spark':json.loads(configmap(resources,'gdelt-config')['spark.json']),'deviations':DEVIATIONS}
    write_json(public/'fixture.json',plan)
    (output/'results').mkdir(mode=0o770)
    (output/'run-native.sh').write_text(script(output,root,run,plan))
    return {'state':'PREPARED_NOT_EXECUTED','run_id':run,'directory':str(output),'expected_revision':revision,
            'owner_command':'bash '+shlex.quote(str(output/'run-native.sh'))+' APPLICATION_IMAGE_ID'}


def script(output,root,run,plan):
    q=shlex.quote;gid=os.getgid();a=plan['aliases']
    volumes=('secrets','master','worker-0','worker-1','driver','denied')
    names=('setup','master','worker-0','worker-1','driver','placement','denied')
    def node(name,mode,secret,memory,alias=None,detach=True,volume=None):
        alias=f'--network-alias {q(alias)} ' if alias else ''
        return f'''docker run {'-d ' if detach else '--rm '}--pull never --name "$run-{name}" --label gdelt.io/qualification="$run" \\
  --network "$run" {alias}--group-add {gid} --cap-drop ALL --security-opt no-new-privileges --memory {memory} --cpus 1 \\
  -e GDELT_CONFIG=/run/config/deployment.json \\
  --mount "type=bind,src=$root/fixture/public/config,dst=/run/config,readonly" \\
  --mount "type=volume,src=$run-secrets,dst=/run/credentials/spark,volume-subpath={secret},readonly" \\
  --tmpfs /run/gdelt:uid=10001,gid=10001,mode=0700,size=16m \\
  --mount "type=volume,src=$run-{volume or name},dst=/work,volume-nocopy=true" \\
  "$image" sh -c 'export POD_IP=$(python -c "import socket;print(socket.gethostbyname(socket.gethostname()))"); exec python -m deployment.node {mode}' '''
    joined=' '.join(f'"$run-{n}"' for n in names);vols=' '.join(f'"$run-{v}"' for v in volumes)
    return f'''#!/usr/bin/env bash
# Local Spark Standalone qualification of an EXISTING application image (argument 1: its local ID).
# Internal network, no published ports, no pulls/pushes/Compose. Volumes retained; removal printed.
set -euo pipefail
image="${{1:?Pass the application image ID built from the committed HEAD}}"
required_kib=3670016
available_kib=$(awk '$1 == "MemAvailable:" {{print $2}}' /proc/meminfo)
if test "$available_kib" -lt "$required_kib"; then
  echo "Need $required_kib KiB MemAvailable; have $available_kib KiB. No Docker action was run." >&2; exit 1
fi
root={q(str(output))}
run={q(run)}
cd {q(str(root))}
for name in {joined}; do
  if docker container inspect "$name" >/dev/null 2>&1; then echo "Refusing to reuse container $name" >&2; exit 1; fi
done
docker image inspect "$image" --format '{{{{.Id}}}}' > "$root/results/application-image-id.txt"
docker run --rm --pull never --network none "$image" python -m deployment.runtime verify > "$root/results/runtime.json"
{q(sys.executable)} -c 'import json,sys; r=json.load(open(sys.argv[1])); p=json.load(open(sys.argv[2])); assert (r["revision"],r["processing_artifact"])==(p["expected_revision"],p["application_artifact"]),"Image is not the expected committed source"' "$root/results/runtime.json" "$root/fixture/public/fixture.json"
cleanup() {{
  for name in master worker-0 worker-1; do docker logs "$run-$name" > "$root/results/$name.log" 2>&1 || true; done
  for name in {joined}; do docker rm -f "$name" >/dev/null 2>&1 || true; done
  docker network rm "$run" >/dev/null 2>&1 || true
  {q(sys.executable)} -m deployment.qualify_spark summarize --results "$root/results" --fixture "$root/fixture/public" || true
  echo "Retained volumes; remove after review with: docker volume rm {' '.join(f'$run-{v}' for v in volumes)}"
}}
trap cleanup EXIT
for volume in {vols}; do docker volume create --label gdelt.io/qualification="$run" "$volume" >/dev/null; done
docker run --rm --pull never --name "$run-setup" --label gdelt.io/qualification="$run" --network none --user 0 \\
  --mount "type=bind,src=$root/fixture/secrets,dst=/qualification,readonly" \\
  {' '.join(f'--mount "type=volume,src=$run-{v},dst=/target/{v}"' for v in volumes)} \\
  "$image" python -m deployment.qualify_spark setup --fixture /qualification --target /target > "$root/results/setup.log" 2>&1
docker network create --internal --label gdelt.io/qualification="$run" "$run" > "$root/results/network-id.txt"
{node('master','spark-master','good','768m',a['master'])} > /dev/null
{node('worker-0','spark-worker','good','2g')} > /dev/null
{node('worker-1','spark-worker','good','2g')} > /dev/null
for i in $(seq 1 60); do
  test "$(docker logs "$run-master" 2>&1 | grep -c 'Registering worker')" -ge 2 && break; sleep 2
done
test "$(docker logs "$run-master" 2>&1 | grep -c 'Registering worker')" -ge 2 || {{ echo 'Workers did not register' >&2; exit 1; }}
date -u +%Y-%m-%dT%H:%M:%S+00:00 > "$root/results/probe-started.txt"
{node('driver','probe','good','1536m',a['driver'],detach=False)} > "$root/results/probe.log" 2>&1
date -u +%Y-%m-%dT%H:%M:%S+00:00 > "$root/results/probe-finished.txt"
docker run --rm --pull never --name "$run-placement" --label gdelt.io/qualification="$run" --network "$run" --cap-drop ALL \\
  --group-add {gid} -e GDELT_CONFIG=/run/config/deployment.json \\
  --mount "type=bind,src=$root/fixture/public/config,dst=/run/config,readonly" \\
  --mount "type=bind,src=$root/results,dst=/evidence" \\
  "$image" python -m deployment.qualify_spark placement --started "$(cat "$root/results/probe-started.txt")" \\
  --finished "$(cat "$root/results/probe-finished.txt")" --output /evidence/placement.json > "$root/results/placement.log" 2>&1
# Negative: a driver holding the WRONG Spark secret must not obtain executors.
set +e
timeout 300 {node('denied','probe','bad','1536m',a['driver'],detach=False)} > "$root/results/denied.log" 2>&1
echo $? > "$root/results/denied-exit.txt"
set -e
'''


def setup(fixture,target):
    """Root, network-less: Secret-like ownership (root:10001, 0440) and writable work volumes."""
    import shutil
    for name in ('good','bad'):
        destination=target/'secrets'/name;destination.mkdir(parents=True)
        shutil.copyfile(fixture/name/'auth-secret',destination/'auth-secret')
        for path in (destination,destination/'auth-secret'):
            os.chown(path,0,10001);os.chmod(path,0o550 if path.is_dir() else 0o440)
    for name in ('master','worker-0','worker-1','driver','denied'):
        os.chown(target/name,10001,10001);os.chmod(target/name,0o750)
    print(json.dumps({'setup':'PASS'}))


def placement(started,finished,output):
    from .node import executor_placement
    from .settings import load
    c=load(os.environ['GDELT_CONFIG'])
    result=executor_placement(c,started,finished,application='gdelt-a1-runtime-probe')
    write_json(output,result);print(json.dumps(result,sort_keys=True))


def last_json(text,key):
    value=None
    for line in text.splitlines():
        try:candidate=json.loads(line)
        except ValueError:continue
        if isinstance(candidate,dict) and key in candidate:value=candidate
    return value


def summarize(results,fixture):
    plan=json.loads((fixture/'fixture.json').read_text())
    read=lambda name:(results/name).read_text() if (results/name).exists() else ''
    checks={}
    runtime=json.loads(read('runtime.json') or '{}')
    checks['image_identity']='PASS' if (runtime.get('revision'),runtime.get('processing_artifact'))==(
        plan['expected_revision'],plan['application_artifact']) else 'FAIL'
    master=read('master.log')
    checks['workers_registered']='PASS' if master.count('Registering worker')>=2 else 'FAIL'
    probe=last_json(read('probe.log'),'observed_worker_hosts')
    checks['probe_two_worker_hosts']='PASS' if probe and probe.get('result')=='PASS' and len(probe['observed_worker_hosts'])>=2 else 'FAIL'
    placed=json.loads(read('placement.json') or '{}')
    checks['executor_placement_two_hosts']='PASS' if len(placed.get('distinct_hosts') or [])>=2 else 'FAIL'
    denied=read('denied.log');exit_code=read('denied-exit.txt').strip()
    refused=exit_code not in ('','0') and any(x in denied for x in ('unresponsive','Authentication','authentication','SASL','Giving up'))
    checks['wrong_secret_refused']='PASS' if refused else 'FAIL'
    result={'schema':SCHEMA,'result':'PASS' if all(v=='PASS' for v in checks.values()) else 'FAIL','run_id':plan['run_id'],
            'checks':checks,'application_image_id':read('application-image-id.txt').strip(),
            'expected_revision':plan['expected_revision'],'processing_artifact':plan['application_artifact'],
            'probe':probe,'placement':placed,'denied_exit_code':exit_code,'deviations':plan['deviations'],
            'scope':'Spark Standalone launch, authenticated encrypted RPC and executor placement on one host; '
                    'not multi-node, Kafka, storage or recovery evidence'}
    write_json(results/'result.json',result);print(json.dumps({'result':result['result'],'checks':checks}))
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__);s=p.add_subparsers(dest='mode',required=True)
    a=s.add_parser('prepare');a.add_argument('--output',type=Path,required=True)
    a.add_argument('--expected-revision',required=True);a.add_argument('--artifact',required=True)
    a=s.add_parser('setup');a.add_argument('--fixture',type=Path,required=True);a.add_argument('--target',type=Path,required=True)
    a=s.add_parser('placement');a.add_argument('--started',required=True);a.add_argument('--finished',required=True)
    a.add_argument('--output',type=Path,required=True)
    a=s.add_parser('summarize');a.add_argument('--results',type=Path,required=True);a.add_argument('--fixture',type=Path,required=True)
    args=p.parse_args()
    try:
        if args.mode=='prepare':print(json.dumps(prepare(args.output,expected_revision=args.expected_revision,artifact=args.artifact),sort_keys=True))
        elif args.mode=='setup':setup(args.fixture,args.target)
        elif args.mode=='placement':placement(args.started,args.finished,args.output)
        else:summarize(args.results,args.fixture)
    except Exception as exc:
        p.exit(1,'Spark qualification '+args.mode+' failed: '+type(exc).__name__+'\n')


if __name__=='__main__':main()
