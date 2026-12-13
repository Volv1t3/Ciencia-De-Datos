"""Host-side demo commands. Standard library only; never prints Compose credentials."""
import argparse
import base64
import json
from pathlib import Path
import subprocess
from urllib.error import HTTPError,URLError
from urllib.request import Request,urlopen
from uuid import uuid4

ROOT=next((p for p in Path(__file__).resolve().parents if (p/'docker-compose.yml').is_file()),Path.cwd())
NAMESPACE='ssd_failure_prediction.pset4'
# Los dos últimos son flujos de demo del video (escenas 5 y 6); ver flows/README.pset4.md.
FLOWS=('verificar_snowflake','bronze_ingestion','datos_end_to_end','alerta_deriva_lote5','revision_reentrenamiento')
ARCHIVES=('smartlog2018ssd.zip','smartlog2019ssd.zip','ssd_failure_label.csv.zip')


def compose_config(project: str):
    output=subprocess.check_output(['docker','compose','-p',project,'--env-file',str(ROOT/'src/res/env/.env'),
                                    '-f',str(ROOT/'docker-compose.yml'),'config','--format','json'],cwd=ROOT)
    return json.loads(output)


def check(config: dict):
    service=config['services']['kestra']
    mount=next(v for v in service['volumes'] if v['target']=='/usr/data/landing')
    if not mount.get('read_only'):raise ValueError('Landing source must be read-only')
    source=Path(mount['source'])
    if not source.is_dir():raise FileNotFoundError(source)
    for name in ARCHIVES:
        path=source/name
        if not path.is_file():raise FileNotFoundError(path)
        print(json.dumps({'archive':name,'bytes':path.stat().st_size}))
    for path in ('src/main/kestra/flows/prepare_bronze.py',
      'src/main/dbt/ssd_failure_prediction/dbt_project.yml',
      'src/res/config/dbt/profiles/profiles.yml','src/main/python/spark/jobs/build_mc1_obt.py',
      'src/main/python/spark/lib/snowflake_io.py','src/test/python/spark/test_build_mc1_obt_contract.py'):
        if not (ROOT/path).is_file():raise FileNotFoundError(path)
    print(json.dumps({'static_check':'passed','landing_source':str(source),
       'landing_target':mount['target'],'read_only':True,'runtime_verified':False}))


class Kestra:
    def __init__(self,config):
        service=config['services']['kestra'];env=service['environment']
        port=next(p['published'] for p in service['ports'] if p['target']==8080)
        self.base='http://127.0.0.1:'+str(port)+'/api/v1'
        credentials=env['ENV_KESTRA_BASIC_AUTH_USERNAME']+':'+env['ENV_KESTRA_BASIC_AUTH_PASSWORD']
        self.auth='Basic '+base64.b64encode(credentials.encode()).decode()

    def request(self,path,*,method='GET',data=None,content_type=None):
        headers={'Authorization':self.auth}
        if content_type:headers['Content-Type']=content_type
        request=Request(self.base+path,data=data,headers=headers,method=method)
        with urlopen(request,timeout=40) as response:
            content=response.read()
        return json.loads(content) if content else None

    def import_flows(self):
        sources={name:(ROOT/f'src/main/kestra/flows/{name}.yml').read_bytes() for name in FLOWS}
        for name,source in sources.items():
            result=self.request('/flows/validate',method='POST',data=source,content_type='application/x-yaml')
            if not isinstance(result,list) or any(r.get('constraints') or r.get('errors') for r in result):
                raise ValueError(f'Kestra rejected {name}: {result}')
            print('VALIDATED',NAMESPACE+'.'+name)
        for name,source in sources.items():
            path='/flows/'+NAMESPACE+'/'+name
            try:self.request(path);exists=True
            except HTTPError as error:
                if error.code!=404:raise
                exists=False
            self.request(path if exists else '/flows',method='PUT' if exists else 'POST',data=source,content_type='application/x-yaml')
            print('IMPORTED',NAMESPACE+'.'+name)

    def run(self,values):
        boundary='pset4-demo-'+uuid4().hex
        body=b''.join((f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n').encode() for key,value in values.items())
        body+=f'--{boundary}--\r\n'.encode()
        result=self.request('/executions/'+NAMESPACE+'/datos_end_to_end',method='POST',data=body,
                            content_type='multipart/form-data; boundary='+boundary)
        print('EXECUTION_ID',result['id']);print('STATE',result['state']['current'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--project-name',default='pset_4')
    sub=parser.add_subparsers(dest='command',required=True)
    sub.add_parser('check');sub.add_parser('import')
    run=sub.add_parser('run')
    run.add_argument('--sample-ingestion',action='store_true',help='Replay only the selected SMART days instead of every dated ZIP member')
    run.add_argument('--bounded-obt',action='store_true',help='Rehearsal: retain bounded staging tables instead of replacing canonical OBT')
    run.add_argument('--smart-2018-start',default='2018-01-03');run.add_argument('--smart-2018-end',default='2018-01-03')
    run.add_argument('--smart-2019-start',default='2019-11-01');run.add_argument('--smart-2019-end',default='2019-11-01')
    run.add_argument('--obt-start',default='2019-11-01');run.add_argument('--obt-end',default='2019-11-04')
    run.add_argument('--ssd-limit',type=int,default=100)
    status=sub.add_parser('status');status.add_argument('execution_id')
    args=parser.parse_args();config=compose_config(args.project_name)
    if args.command=='check':check(config);return
    client=Kestra(config)
    if args.command=='import':client.import_flows()
    elif args.command=='status':
        result=client.request('/executions/'+args.execution_id)
        print(json.dumps({'id':result['id'],'state':result['state']['current'],
          'tasks':[{'task':t['taskId'],'state':t['state']['current']} for t in result.get('taskRunList',[])]},indent=2))
    else:
        check(config)
        values={key:getattr(args,key) for key in ('smart_2018_start','smart_2018_end','smart_2019_start','smart_2019_end','obt_start','obt_end','ssd_limit')}
        values['publish_obt']=str(not args.bounded_obt).lower()
        values['replay_all_archives']=str(not args.sample_ingestion).lower()
        values['dbt_container']=args.project_name+'-dbt-ui-backend-1'
        values['snowpark_container']=args.project_name+'-snowpark-connect-1'
        client.import_flows()
        client.run(values)


if __name__=='__main__':
    try:main()
    except HTTPError as error:raise SystemExit(f'Kestra HTTP {error.code}. Check service URL, authentication and flow validation in the UI.')
    except URLError:raise SystemExit('Kestra is unreachable. Start Docker Desktop and the PSet4 services first.')
