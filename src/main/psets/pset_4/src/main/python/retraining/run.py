"""Kestra entry point: wrap an actual training command with durable event markers."""
import argparse
import os
from pathlib import Path
from operational.logging import bind_context,configure_logging
from simulacion.storage import Store
from retraining.events import TrainingJournal


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--attempt-id',required=True,help='Unique stable ID for this real training attempt')
    parser.add_argument('--training-run-id',default='',help='New MLflow run ID, if already allocated')
    parser.add_argument('--run-metadata',type=Path,help='Trainer output JSON containing the new run_id')
    parser.add_argument('--scenario',choices=['clean','drift'])
    parser.add_argument('--batch-id',type=int)
    parser.add_argument('--logical-at')
    parser.add_argument('--reattach', action='store_true', help='El comando receptor deduplica el trabajo')
    parser.add_argument('command',nargs=argparse.REMAINDER)
    args=parser.parse_args(argv);command=args.command
    if command and command[0]=='--':command=command[1:]
    if not command:parser.error('An actual training command is required after --')
    configure_logging('kestra',os.getenv('KESTRA_LOG_DIR','/var/log/pset4/kestra'))
    store=Store(Path(os.getenv('SIMULATIONS_DIR','/workspace/simulations')),os.environ['SIMULATION_ID'])
    if not store.read('manifest.json'):parser.error('Simulation manifest must already exist')
    contract=store.read('manifest.json')['config']['contract']
    scope={k:v for k,v in {'scenario':args.scenario,'batch_id':args.batch_id,
            'model_version':contract['version'],'run_id':contract['run_id']}.items() if v is not None}
    with bind_context(execution_id=os.getenv('KESTRA_EXECUTION_ID','manual'),
                      flow_id=os.getenv('KESTRA_FLOW_ID','manual'),task_id=os.getenv('KESTRA_TASK_ID','training')):
        return TrainingJournal(store).run(args.attempt_id,command,scope=scope,
                         logical_at=args.logical_at,training_run_id=args.training_run_id,metadata_path=args.run_metadata,reattach=args.reattach)


if __name__=='__main__':raise SystemExit(main())
