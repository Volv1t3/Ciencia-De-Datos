"""Run on the operator host against an API configured with an isolated demo alias."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import time
import requests
from registry.client import Client
from registry.transitions import Transitions


def main() -> None:
    parser=argparse.ArgumentParser()
    parser.add_argument('--model',default='ssd-failure-modelo')
    parser.add_argument('--alias',required=True)
    parser.add_argument('--api-url',required=True)
    parser.add_argument('--container',required=True)
    parser.add_argument('--initial-version',default='5')
    parser.add_argument('--target-version',default='6')
    parser.add_argument('--output',default='docs/evidencia/rollback_registry_live.json')
    parser.add_argument('--input-file',default='tests/fixtures/prediction_regression.json')
    args=parser.parse_args()
    if not args.alias.startswith('pset4_rollback_demo_') or args.initial_version==args.target_version:
        raise ValueError('Use an isolated demo alias and distinct versions')
    client=Client(os.getenv('MLFLOW_REGISTRY_URI','http://127.0.0.1:5050'))
    manager=Transitions(client,os.getenv('REGISTRY_STATE_DIR','src/res/operational/registry'),{})
    name,alias=args.model,args.alias
    url=args.api_url.rstrip('/')
    session=requests.Session()
    def image_id():
        return subprocess.check_output(['docker','inspect',args.container,'--format','{{.Image}}'],text=True).strip()
    proof={'alias':alias,'model':name,'steps':[],'completed':False,
           'production_champion_before':client.alias(name,'champion')['version'],'image_before':image_id()}
    example=json.loads(Path(args.input_file).read_text())
    payload=example['inputs'][0] if 'inputs' in example else example

    def verify(version):
        deadline=time.monotonic()+180
        while time.monotonic()<deadline:
            try:
                response=session.get(url+'/modelo',timeout=10)
            except requests.RequestException:
                time.sleep(2)
                continue
            if response.ok:
                model=response.json()
                if model['alias']!=alias or model['nombre']!=name:
                    raise ValueError('API must serve the isolated demo alias')
                if model['version']==version and not model['fallback']:
                    break
            time.sleep(2)
        else:
            raise RuntimeError('API did not load version '+version)
        response=session.post(url+'/predecir',json=payload,headers={
            'X-Model-Version':version,'X-Model-Run-ID':model['run_id']},timeout=30)
        response.raise_for_status()
        output=response.json()
        if output['version_modelo']!=version or output['fallback']:
            raise ValueError('Unexpected inference identity')
        proof['steps'].append({'registry_version':client.alias(name,alias)['version'],
                               'modelo':model,'prediction':output})
        print('VERIFIED',version,output['id_prediccion'],flush=True)

    try:
        verify(args.initial_version)
        proof['forward_transition']=manager.demonstrate(name,alias,args.target_version,args.initial_version)
        verify(args.target_version)
        proof['rollback_transition']=manager.rollback(name,alias,args.target_version)
        verify(args.initial_version)
        proof['completed']=True
    finally:
        try:
            current=client.alias(name,alias)
            if current and current['version']==args.target_version:
                manager.reconcile(name,alias)
                manager.rollback(name,alias,args.target_version)
            elif current is None or current['version']!=args.initial_version:
                raise ValueError('Unexpected external alias state; refusing to overwrite it')
        finally:
            proof['production_champion_after']=client.alias(name,'champion')['version']
            proof['image_after']=image_id()
            Path(args.output).write_text(json.dumps(proof,indent=2)+'\n')
    if proof['image_before']!=proof['image_after'] or proof['production_champion_before']!=proof['production_champion_after']:
        raise ValueError('Demo changed image or production alias')
    print('ROLLBACK_SUCCESS_WITHOUT_REBUILD',flush=True)

if __name__=='__main__':main()
