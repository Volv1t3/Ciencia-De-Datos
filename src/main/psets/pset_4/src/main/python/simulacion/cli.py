"""Kestra production-simulation tasks, with an explicit historical clock."""
import argparse
from datetime import date
import fcntl
import logging
import os
from pathlib import Path
from kestra_ingestion.provision import provision
from operational.logging import configure_logging,bind_context
from simulacion.client import PredictionClient
from simulacion.repository import Repository
from simulacion.runner import initialize,predict_batch,evaluate_due
from simulacion.storage import Store


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('command',choices=['init','predict','evaluate','finish'])
    args=parser.parse_args()
    identity=os.getenv('SIMULATION_ID','pset4_nov2019')
    batch_id=int(os.getenv('SIMULATION_BATCH_ID','1'))
    if not 1<=batch_id<=8:raise ValueError('Invalid batch id')
    configure_logging('kestra',os.getenv('KESTRA_LOG_DIR','/var/log/pset4/kestra'))
    store=Store(os.getenv('SIMULATIONS_DIR','/workspace/simulations'),identity)
    repo=Repository(os.getenv('SIMULATION_SOURCE_TABLE','S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC1_RN'))
    client=PredictionClient(os.getenv('PREDICTION_API_URL','http://api:8000'))
    context={k:os.getenv(v,'manual') for k,v in {'execution_id':'KESTRA_EXECUTION_ID','flow_id':'KESTRA_FLOW_ID','task_id':'KESTRA_TASK_ID'}.items()}
    with bind_context(**context,simulation_id=identity,batch_id=batch_id):
        logger=logging.getLogger('pset4.kestra.simulation')
        with (store.directory/'.run.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            try:
                if args.command=='init':
                    provision(Path(os.getenv('AUDIT_DDL_DIR','/app/sql')))
                    initialize(repo,client,store,identity,int(os.getenv('SIMULATION_DISK_LIMIT','2048')))
                elif args.command=='predict':
                    predict_batch(repo,client,store,batch_id,os.getenv('TRANSACTIONS_DIR','/workspace/transactions'))
                else:
                    manifest=store.read('manifest.json')
                    if manifest is None:raise ValueError('Missing simulation manifest')
                    if args.command=='finish' and not all(b['scored'] for b in manifest['batches']):
                        raise ValueError('Cannot finish before all eight batches are scored')
                    clock=(manifest['batches'][-1]['available_on'] if args.command=='finish' else manifest['batches'][batch_id-1]['end'])
                    evaluate_due(repo,store,date.fromisoformat(clock))
                logger.info('simulation_'+args.command+'_completed')
            except Exception as error:
                logger.error('simulation_'+args.command+'_failed',extra={'error_type':type(error).__name__})
                raise SystemExit(1) from None

if __name__=='__main__':main()
