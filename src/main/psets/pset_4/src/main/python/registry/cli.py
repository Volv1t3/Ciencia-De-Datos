"""Explicit operator commands; planning never changes MLflow aliases."""
import argparse
import json
import os
from pathlib import Path
from registry.client import Client
from registry.transitions import Transitions
from retraining.evidence import Evaluation
from retraining.promocion import decide,paired_variation
from retraining.evaluacion import evaluate_scores


def main():
    configured=os.getenv('REGISTRY_CONFIG_DIR')
    config=Path(configured) if configured else next((root/'src/res/config/registry' for root in Path(__file__).resolve().parents if (root/'src/res/config/registry').is_dir()),Path('/app/registry-config'))
    parser=argparse.ArgumentParser();sub=parser.add_subparsers(dest='command',required=True)
    cv=sub.add_parser('cv-summary');cv.add_argument('--champion-model',required=True);cv.add_argument('--challenger-model',required=True);cv.add_argument('--k',type=int,required=True)
    ev=sub.add_parser('evaluate');ev.add_argument('--scores',required=True);ev.add_argument('--metadata',required=True);ev.add_argument('--k',type=int,required=True);ev.add_argument('--output',required=True)
    for command in ('plan','promote'):
        p=sub.add_parser(command);p.add_argument('--champion',required=True);p.add_argument('--challenger',required=True);p.add_argument('--alias',default='champion')
    rb=sub.add_parser('rollback');rb.add_argument('--model',required=True);rb.add_argument('--alias',default='champion');rb.add_argument('--expected-version',required=True)
    rc=sub.add_parser('reconcile');rc.add_argument('--model',required=True);rc.add_argument('--alias',default='champion')
    args=parser.parse_args();csv_path=config/'costo_por_pliegue.csv'
    if args.command=='cv-summary':result=paired_variation(csv_path,args.champion_model,args.challenger_model,args.k)
    elif args.command=='evaluate':
        import pandas as pd
        path=Path(args.scores);frame=pd.read_csv(path,dtype={'SSD_KEY':'string'}) if '.csv' in path.suffixes else pd.read_parquet(path)
        result=evaluate_scores(frame,json.loads(Path(args.metadata).read_text()),args.k,csv_path).to_dict()
        with Path(args.output).open('x') as out:json.dump(result,out,indent=2,allow_nan=False)
    else:
        if args.command in ('plan','promote'):
            champion=Evaluation.from_dict(json.loads(Path(args.champion).read_text()));challenger=Evaluation.from_dict(json.loads(Path(args.challenger).read_text()))
            if args.command=='plan':
                print(json.dumps(decide(champion,challenger,csv_path),indent=2));return
        client=Client(os.getenv('MLFLOW_REGISTRY_URI','http://127.0.0.1:5050'))
        manager=Transitions(client,os.getenv('REGISTRY_STATE_DIR','src/res/operational/registry'),json.loads((config/'reference.json').read_text()))
        result=(manager.promote(champion,challenger,csv_path,args.alias) if args.command=='promote' else manager.reconcile(args.model,args.alias) if args.command=='reconcile' else manager.rollback(args.model,args.alias,args.expected_version))
    print(json.dumps(result,indent=2,allow_nan=False))

if __name__=='__main__':main()
