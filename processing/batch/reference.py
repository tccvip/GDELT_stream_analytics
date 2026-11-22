"""Rebuild from the frozen archives; never copy streaming Silver."""
from dataclasses import replace
import json
from pathlib import Path
import sys
import time

from storage.config import Settings
from storage.control import Control
from storage.bronze.remote import Bronze
from storage.objects import Objects
from storage.silver import Silver
from storage.gold import Gold
from storage.local import atomic_json,now
from processing.streaming.job import spark_session
from processing.comparison import compare,GOLD_EXCLUSIONS


def run(contract_path,directory,ivy):
    contract=json.loads(Path(contract_path).read_text());root=Path(directory).resolve();root.mkdir(parents=True,exist_ok=True)
    begun=time.monotonic();started=now();settings=replace(Settings.environment('CANONICAL'),namespace=contract['silver_namespace'])
    c=Control(settings.control_dsn);bronze=Bronze(settings,Objects(settings,role='OWNER'),c)
    streamhead=c.get('heads',settings.namespace)
    batch=bronze.load_batch(contract['batch_id'])
    if set(streamhead['complete_source_versions'])!=set(batch['versions']):
        raise ValueError('Reference validation requires every selected source processed')
    repair=c.get('repairs','repair:gold:'+contract['gold_namespace'])
    if repair and repair['state']!='COMPLETE':raise ValueError('Required repairs have not completed')
    scope=c.get('heads','m06:scope:'+contract['gold_namespace'])
    spark=spark_session(settings,ivy)
    try:
        refsettings=replace(settings,namespace='p3_ref_'+contract['query_epoch'][:12])
        ref=Silver(refsettings,bronze,spark);ref.ingest(batch['batch_id'])
        _,actual=Silver(settings,bronze,spark).read_head();_,expected=ref.read_head()
        canonical={}
        for name in actual:
            # Distributed exact comparison of canonical relations, including provenance.
            if actual[name].exceptAll(expected[name]).limit(1).count() or expected[name].exceptAll(actual[name]).limit(1).count():
                raise AssertionError('Canonical mismatch: '+name)
            canonical[name]=actual[name].count()
        reference_gold=Gold(refsettings,bronze,spark,'p3_refgold_'+contract['query_epoch'][:12])
        record=reference_gold.run(scope['ends'],contract['as_of'],refsettings.namespace)
        gold=Gold(settings,bronze,spark,contract['gold_namespace'])
        manifest,actual=gold.read();refmanifest,expected=reference_gold.read()
        assert not manifest['pending_correction']
        comparisons={name:compare(actual[name],expected[name],GOLD_EXCLUSIONS) for name in actual}
        result={'result':'PASS','command':sys.argv,'started_at':started,'finished_at':now(),
                'duration_seconds':time.monotonic()-begun,'exit_status':0,'input_batch':batch['batch_id'],
                'reference_namespace':refsettings.namespace,'canonical_counts':canonical,'gold':comparisons,
                'stream_generation':manifest['generation_id'],'reference_generation':refmanifest['generation_id'],
                'ends':scope['ends'],'reference_input':'independent reads of the same frozen Bronze archives'}
        atomic_json(root/'reference-result.json',result);print(json.dumps(result))
    finally:spark.stop();c.close()
