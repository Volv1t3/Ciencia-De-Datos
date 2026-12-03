"""Bounded, serialized ingestion and archive acknowledgement owned by Kestra."""
import fcntl
import json
import logging
import os
from pathlib import Path
from datetime import datetime, timezone
from uuid import uuid4
from operational.json import canonical_json
from operational.filesystem import sync_directory
from operational.logging import bind_context, current_context
from kestra_ingestion.records import prepare_record

class Consumer:
    def __init__(self, directory, writer):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.writer = writer

    def _publish_archive(self,path,value):
        source=value.get('mdc',{})
        fields={key:source[key] for key in ('request_id','trace_id') if key in source}
        with bind_context(**fields,prediction_id=value['output']['id_prediccion'],
                          model_version=value['output']['version_modelo'],run_id=value['output']['run_id']):
            destination=self.directory/'processed'/value['timestamp'][:10]
            destination.mkdir(parents=True,exist_ok=True)
            acknowledged={**value,'ingestion':{**current_context(),'timestamp':datetime.now(timezone.utc).isoformat()}}
            temporary=destination/(str(uuid4())+'.tmp')
            try:
                with temporary.open('x') as stream:
                    stream.write(canonical_json(acknowledged)+'\n')
                    stream.flush();os.fsync(stream.fileno())
                os.replace(temporary,destination/path.name)

            finally:
                temporary.unlink(missing_ok=True)
            return destination,acknowledged['ingestion']

    def _archive_many(self,chunk):
        published=[]
        # Publish every committed record before acknowledging any input. On failure,
        # pending inputs survive and SQL MERGE safely absorbs a replay.
        for path,value in chunk:
            destination,context=self._publish_archive(path,value)
            published.append((path,value,context,destination))
        for destination in {row[3] for row in published}:
            sync_directory(destination,'kestra')
        for path,value,context,_ in published:
            path.unlink()
            with bind_context(**{k:v for k,v in context.items() if k!='timestamp'}):
                logging.getLogger('pset4.kestra.ingestion').info('classification_ingested',extra={'input_sha256':value['idempotency_key']})
        for parent in {row[0].parent for row in published}:
            sync_directory(parent,'kestra')

    def drain(self):
        count=0
        with (self.directory/'.ingestion.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            paths=sorted((self.directory/'pending').glob('*.jsonl'))
            # Bound transaction payload, not only record count. Full feature vectors
            # are large and Snowflake bind values have size limits.
            def chunks():
                chunk=[];size=0
                for path in paths:
                    value=prepare_record(json.loads(path.read_text()))
                    encoded_size=len(canonical_json(value).encode('utf-8'))
                    if encoded_size>12*1024*1024:raise ValueError('Audit record too large')
                    if chunk and (len(chunk)>=1024 or size+encoded_size>12*1024*1024):
                        yield chunk
                        chunk=[];size=0
                    chunk.append((path,value));size+=encoded_size
                if chunk:yield chunk
            for chunk in chunks():
                if callable(getattr(self.writer,'write_many',None)):
                    self.writer.write_many([value for _,value in chunk])
                    self._archive_many(chunk)
                    count+=len(chunk)
                else:
                    for path,value in chunk:
                        self.writer.write(value)
                        self._archive_many([(path,value)])
                        count+=1
        return count
