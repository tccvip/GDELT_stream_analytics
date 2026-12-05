"""Retained real HTTP-source Events/Mentions/GKG replay through unchanged M06."""
from ingestion.publisher.security import client_config
import argparse
from datetime import timedelta
import json
from pathlib import Path
import subprocess
import sys
import time
import uuid
from confluent_kafka.admin import AdminClient,NewTopic
from ingestion.parsers.common import timestamp
from ingestion.publisher.kafka import KafkaPublisher,KafkaSettings
from storage.bronze.remote import Bronze
from storage.config import Settings as StorageSettings
from storage.control import Control
from storage.objects import Objects
from storage.publication import publish,destination
from storage.manifests import artifact
from storage.local import atomic_json,now
from processing.evidence import snapshot
from serving.config import Settings
from serving.clickhouse.client import Client
from serving.projection import digest


def prepare(root,slot):
    root=Path(root).resolve();root.mkdir(parents=True,exist_ok=False);started=now();begun=time.monotonic()
    settings=StorageSettings.environment('INGESTION');c=Control(settings.control_dsn)
    bronze=Bronze(settings,Objects(settings,role='BRONZE'),c)
    try:
        selected=[]
        for row in c.rows('sources'):
            source=row.get('source',{})
            if row['state']=='REGISTERED' and source.get('slot')==slot and 'data.gdeltproject.org' in source.get('url',''):
                m=bronze.registered(row['id'])
                if m.get('retrieval_transport')=='http':selected.append(m)
        keys={(m['dataset'],m['feed']) for m in selected}
        if len(selected)!=6 or keys!={(d,f) for d in ('events','mentions','gkg') for f in ('main','translingual')}:
            raise ValueError('Require exactly one verified HTTP archive for all three datasets and both feeds at the selected slot')
        key=uuid.uuid4().hex[:12];prefix='p4-real-'+key;bootstrap='localhost:9092'
        import os
        bootstrap=os.environ.get('KAFKA_BOOTSTRAP_SERVERS',bootstrap)
        topics=[prefix+'.'+name for name in ('events','mentions','gkg')]
        admin=AdminClient(client_config(bootstrap))
        for future in admin.create_topics([NewTopic(t,3,1) for t in topics]).values():future.result(15)
        batch=bronze.freeze('p4_real_'+key,[m['file_version_id'] for m in selected],*artifact())
        producer=KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap,topic_prefix=prefix))
        publications=[]
        try:
            dest=destination(producer,key)
            for m in selected:
                result=publish(bronze,m['file_version_id'],producer,key,incarnation=dest);publications.append(result)
                print('Real published',m['dataset'],m['feed'],result['bound']['counts'],flush=True)
        finally:producer.close()
        accepted=sum(p['bound']['counts']['accepted'] for p in publications)
        end=timestamp(slot)+timedelta(minutes=15)
        contract={'schema':'m06-checkpoint-v1','query_epoch':key,'bootstrap':bootstrap,
                  'cluster_id':dest['cluster_id'],'destination':dest,'artifact':artifact()[1],
                  'source_artifact':snapshot(),'batch_id':batch['id'],
                  'publications':{p['source_version']:p['id'] for p in publications},
                  'silver_namespace':'p4_live_'+key,'gold_namespace':'p4_real_'+key,
                  'initial_offsets':{t:{str(p):0 for p in range(3)} for t in topics},
                  'ends':[end.isoformat()],'as_of':now(),'max_offsets':max(1,min(2000,accepted//2))}
        atomic_json(root/'contract.json',contract)
        atomic_json(root/'input.json',{'started_at':started,'finished_at':now(),'command':sys.argv,
            'duration_seconds':time.monotonic()-begun,'source_manifests':selected,'frozen_batch':batch,
            'publications':publications,'accepted_transport_records':accepted,
            'historical_qualification':'One retained quarter-hour of real source data, both feeds; no eligible 28-day historical qualification'})
        print('Prepared real-data contract',root/'contract.json',flush=True)
    finally:c.close()


def run(root,*,verify_only=False):
    root=Path(root).resolve();contract=json.loads((root/'contract.json').read_text());commands=[];started=now();begun=time.monotonic()
    def execute(label,args):
        cmd=[sys.executable,'-B','-m',*args];stamp=now();start=time.monotonic()
        with (root/(label+'.log')).open('x') as log:status=subprocess.run(cmd,stdout=log,stderr=subprocess.STDOUT,timeout=1800).returncode
        commands.append({'command':cmd,'started_at':stamp,'duration_seconds':time.monotonic()-start,
                         'exit_status':status,'log':str(root/(label+'.log'))})
        atomic_json(root/'commands.json',{'commands':commands})
        if status!=0:raise AssertionError(label+' failed; see retained log')
    if not verify_only:
        execute('m06-real',['processing','run','--contract',str(root/'contract.json'),'--directory',str(root/'runtime'),'--available-now'])
        execute('m07-real',['serving','publish','--gold-namespace',contract['gold_namespace'],'--directory',str(root/'publication')])
    else:
        commands=json.loads((root/'commands.json').read_text())['commands']
    c=Control(StorageSettings.environment('CANONICAL').control_dsn);ch=Client(Settings.environment('reader'))
    try:
        scope={'scope':contract['gold_namespace']};release=ch.query('SELECT * FROM active_releases WHERE scope={scope:String}',scope)[0]
        head=c.get('heads','gold:'+contract['gold_namespace']);assert release['source_generation']==head['generation_id']
        plan=c.get('operations',head['operation_id'])['plan'];silver=c.get('heads',contract['silver_namespace'])
        assert len(silver['complete_source_versions'])==6
        receipt=next(r for r in c.rows('heads') if r.get('plan',{}).get('publication_id')==release['publication_id'])
        counts={}
        for name,inventory in receipt['plan']['inventory'].items():
            rows=ch.query('SELECT * FROM active_'+name+' WHERE scope={scope:String}',scope)
            assert digest(rows)==(inventory['count'],inventory['sha256']);counts[name]=len(rows)
        bursts=ch.query("SELECT eligibility,count() AS rows,max(support) AS max_support FROM active_bursts WHERE scope={scope:String} GROUP BY eligibility ORDER BY eligibility",scope)
        assert not any(row['eligibility']=='RANKED' for row in bursts),'One quarter-hour must not qualify a historical burst'
        from serving.dashboard.verify import run as verify_dashboard
        endpoint=(timestamp(json.loads((root/'input.json').read_text())['source_manifests'][0]['source_slot_utc'])+timedelta(minutes=15)).strftime('%Y-%m-%d %H:%M:%S.000000')
        dashboard=verify_dashboard(contract['gold_namespace'],release['publication_id'],endpoint,expect_ranked=False)
        atomic_json(root/'dashboard-result.json',dashboard)
        result={'result':'PASS','started_at':started,'finished_at':now(),'command':sys.argv,'commands':commands,
                'duration_seconds':time.monotonic()-begun,'verification_only':verify_only,'scope':contract['gold_namespace'],
                'publication_id':release['publication_id'],'source_generation':release['source_generation'],
                'topic_inventory':contract['destination'],'checkpoint':str(root/'runtime/checkpoint'),
                'micro_batches':len(list((root/'runtime/checkpoint.batches').glob('*.complete.json'))),
                'counts':counts,'canonical_counts':silver['canonical_counts'],'input':str(root/'input.json'),
                'baseline_eligibility':bursts,'dashboard':dashboard,'endpoint':endpoint,
                'historical_qualification':'Real single-slot replay; 15-minute source scope complete, 1h/24h and historical training incomplete; no live-news or eligible burst claim'}
        atomic_json(root/('verification-result.json' if verify_only else 'result.json'),result);print('Real-data M06/M07/M08 PASS',root,flush=True)
    finally:c.close()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('mode',choices=['prepare','run','verify'])
    p.add_argument('--directory',required=True,type=Path);p.add_argument('--slot',default='20261106001500')
    args=p.parse_args()
    if args.mode=='prepare':prepare(args.directory,args.slot)
    else:run(args.directory,verify_only=args.mode=='verify')
