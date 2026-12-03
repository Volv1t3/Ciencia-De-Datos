"""Explicit local integration check. Uses isolated fixtures, never production events.

Run from pset_4 with PYTHONPATH=src/main/python using the project interpreter.
Requires Docker, the local Grafana service and Node >=23 (TypeScript stripping).
The official Grafana 11.6 annotation transformer is fetched for version-matched checks.
"""
import json
from pathlib import Path
import subprocess
import tempfile
import time
from uuid import uuid4
import requests
from monitoreo.alert_lifecycle import AlertLedger
from monitoreo.events import read_events
from operational.logging import bind_context
from retraining.events import TrainingJournal
from simulacion.storage import Store


def docker(*args):
    return subprocess.check_output(['docker',*args],text=True).strip()


def until(function):
    deadline=time.monotonic()+40
    while True:
        try:
            result=function()
            if result:return result
        except requests.RequestException:pass
        if time.monotonic()>deadline:raise TimeoutError('Fixture service did not become ready')
        time.sleep(.5)


def main():
    prefix='pset4-events-fixture-'+uuid4().hex[:8]
    exporter=prefix+'-exporter';prometheus=prefix+'-prometheus';uid=prefix
    config=json.loads(docker('compose','-p','pset_4','--env-file','src/res/env/.env','config','--format','json'))['services']
    gf=config['grafana'];port=next(p['published'] for p in gf['ports'] if p['target']==3000)
    base='http://127.0.0.1:'+str(port)
    session=requests.Session();session.auth=(gf['environment']['GF_SECURITY_ADMIN_USER'],gf['environment']['GF_SECURITY_ADMIN_PASSWORD'])
    network=next(iter(json.loads(docker('inspect','pset_4-grafana-1'))[0]['NetworkSettings']['Networks']))
    health=session.get(base+'/api/health',timeout=20);health.raise_for_status()
    assert health.json()['version']=='11.6.0','Verify annotation code against the installed Grafana version'
    created=[];datasource=False
    result={}
    try:
        with tempfile.TemporaryDirectory(prefix='pset4-events-fixture-') as temporary:
            root=Path(temporary);store=Store(root/'simulations','fixture_events_transport')
            store.write('manifest.json',{'simulation_id':'fixture_events_transport','config':{'contract':{'version':'fixture','run_id':'fixture-model'}}})
            scope={'simulation_id':'fixture_events_transport','scenario':'clean','batch_id':1,'model_version':'fixture','run_id':'fixture-model'}
            ledger=AlertLedger(store)
            with bind_context(execution_id='fixture-execution',flow_id='fixture-flow',task_id='fixture-task'):
                from operational.logging import current_context
                ledger.observe(scope,[{'metric':'psi','feature':'age','value':.5}],'2019-11-04',current_context())
                ledger.observe(scope,[],'2019-12-04',current_context())
                TrainingJournal(store).run('fixture-training',['python3','-c','pass'],scope=scope,logical_at='2019-12-04',training_run_id='fixture-new-run')
            events=read_events(store.directory);assert len(events)==4
            docker('run','-d','--name',exporter,'--network',network,'--mount',f'type=bind,src={root / "simulations"},dst=/workspace/simulations,readonly',
                   '-e','SIMULATIONS_DIR=/workspace/simulations','-e','MONITORING_SIMULATION_ID=fixture_events_transport',
                   'pset_4-monitoring-exporter','python','-m','monitoreo.exporter');created.append(exporter)
            cfg=root/'prometheus.yml';cfg.write_text(f'global:\n  scrape_interval: 1s\nscrape_configs:\n  - job_name: fixture_events\n    static_configs:\n      - targets: ["{exporter}:9108"]\n');cfg.chmod(0o644)
            docker('run','-d','--name',prometheus,'--network',network,'-p','127.0.0.1::9090','--mount',f'type=bind,src={cfg},dst=/etc/prometheus/prometheus.yml,readonly',
                   'prom/prometheus:v3.2.1','--config.file=/etc/prometheus/prometheus.yml');created.append(prometheus)
            pport=json.loads(docker('inspect',prometheus))[0]['NetworkSettings']['Ports']['9090/tcp'][0]['HostPort']
            prom='http://127.0.0.1:'+pport
            def query(expression):
                r=requests.get(prom+'/api/v1/query',params={'query':expression},timeout=10);r.raise_for_status();return r.json()['data']['result']
            until(lambda:len(query('pset4_event_timestamp_seconds'))==4)
            before=query('pset4_event_timestamp_seconds')
            docker('restart',exporter)
            until(lambda:query('up{job="fixture_events"}')[0]['value'][1]=='1')
            # Several real scrapes of the same four events exercise duplicate grouping.
            time.sleep(3)
            after=query('pset4_event_timestamp_seconds')
            signatures=lambda rows:sorted((r['metric']['event_id'],r['value'][1]) for r in rows)
            assert signatures(before)==signatures(after)
            r=session.post(base+'/api/datasources',json={'uid':uid,'name':prefix,'type':'prometheus','access':'proxy',
                 'url':f'http://{prometheus}:9090','jsonData':{'timeInterval':'1s','httpMethod':'POST'}},timeout=20)
            r.raise_for_status();datasource=True
            dashboard=json.loads(Path('src/main/grafana/dashboards/batch-monitoring.json').read_text())
            annotations=dashboard['annotations']['list'];queries=[]
            end=int(time.time()*1000);start=end-60000
            for index,annotation in enumerate(annotations):
                expression=annotation['expr'].replace('$simulation','fixture_events_transport').replace('$scenario','clean').replace('$batch','1')
                expression=expression.replace('${__from}',str(start)).replace('${__to}',str(end))
                queries.append({'refId':str(index),'datasource':{'type':'prometheus','uid':uid},'expr':expression,
                                'range':True,'instant':False,'intervalMs':1000,'maxDataPoints':1000})
            r=session.post(base+'/api/ds/query',json={'from':str(start),'to':str(end),'queries':queries},timeout=30)
            r.raise_for_status();backend=r.json()
            for response in backend['results'].values():assert not response.get('error'),response
            # Execute the actual version-pinned annotation transformation, not a rewritten algorithm.
            source_url='https://raw.githubusercontent.com/grafana/grafana/v11.6.0/packages/grafana-prometheus/src/datasource.ts'
            r=requests.get(source_url,timeout=20);r.raise_for_status();source=r.text
            start_at=source.index('  processAnnotationResponse = ')
            end_at=source.index('  // By implementing getTagKeys',start_at)
            function=source[start_at:end_at].replace('  processAnnotationResponse = ','const processAnnotationResponse = ',1)
            (root/'transform.ts').write_text(function)
            (root/'input.json').write_text(json.dumps({'backend':backend,'annotations':annotations}))
            harness=r'''
const fs=require('node:fs');
const {stripTypeScriptTypes}=require('node:module');
const input=JSON.parse(fs.readFileSync(process.argv[2],'utf8'));
const toDataQueryResponse=({data})=>({data:Object.values(data.results).flatMap(r=>r.frames||[]).map(f=>({meta:f.schema.meta,fields:f.schema.fields.map((field,i)=>({...field,values:f.data.values[i]}))}))});
const rangeUtil={intervalToSeconds:(s)=>{const m=s.match(/([\d.]+)(ms|s|m|h)/);return Number(m[1])*({ms:.001,s:1,m:60,h:3600}[m[2]]);}};
const renderLegendFormat=(template,labels)=>template.replace(/{{\s*(\w+)\s*}}/g,(_,key)=>labels[key]||'');
const ANNOTATION_QUERY_STEP_DEFAULT='60s';
const fn=stripTypeScriptTypes(fs.readFileSync(process.argv[3],'utf8'));
const execute=new Function('toDataQueryResponse','rangeUtil','renderLegendFormat','ANNOTATION_QUERY_STEP_DEFAULT',fn+';return processAnnotationResponse;');
const transform=execute(toDataQueryResponse,rangeUtil,renderLegendFormat,ANNOTATION_QUERY_STEP_DEFAULT);
const output=input.annotations.flatMap((annotation,i)=>transform({annotation},{results:{[i]:input.backend.results[i]}}));
process.stdout.write(JSON.stringify(output));
'''
            # Raw Python strings retain regex backslashes, so use one slash in JS.
            harness=harness.replace('\\\\','\\')
            (root/'check.cjs').write_text(harness)
            markers=json.loads(subprocess.check_output(['node',str(root/'check.cjs'),str(root/'input.json'),str(root/'transform.ts')],text=True))
            assert len(markers)==4,len(markers)
            for event in events:
                matches=[m for m in markers if event['event_id'] in m['text']];assert len(matches)==1
                marker=matches[0];assert marker['time']==int(event['occurred_at']*1000)
                assert marker['timeEnd']==marker['time']
            assert query('pset4_event_timestamp_seconds{scenario="drift"}')==[]
            assert query('(pset4_event_timestamp_seconds >= 1572566400) <= 1575158400')==[]
            result={'fixture_only':True,'grafana_version':'11.6.0','source':source_url,'durable_events':4,
                    'markers_after_repeated_scrapes':len(markers),'exporter_restart_preserves_ids_and_times':True,
                    'all_markers_match_original_milliseconds':True,'all_markers_are_points':True,
                    'logical_2019_window_does_not_relocate_real_events':True,
                    'markers':[{'time':m['time'],'timeEnd':m['timeEnd'],'title':m['title']} for m in markers]}
            print(json.dumps(result,indent=2))
            Path('docs/evidencia/event_transport_fixture.json').write_text(json.dumps(result,indent=2)+'\n')
    finally:
        if datasource:session.delete(base+'/api/datasources/uid/'+uid,timeout=20).raise_for_status()
        for name in reversed(created):docker('rm','-f','-v',name)


if __name__=='__main__':main()
