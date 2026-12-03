"""Small, crash-safe orchestration manifests; production features remain in Snowflake."""
import json
import re
import os
from pathlib import Path
from uuid import uuid4
from operational.json import canonical_json
from operational.filesystem import sync_directory

class Store:
    def __init__(self, root, simulation_id):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}",simulation_id):
            raise ValueError("Invalid simulation id")
        self.directory=Path(root)/simulation_id
        self.directory.mkdir(parents=True,exist_ok=True)

    def read(self, name, default=None):
        path=self.directory/name
        return json.loads(path.read_text()) if path.exists() else default

    def write(self,name,value):
        path=self.directory/name
        temporary=self.directory/(str(uuid4())+".tmp")
        try:
            with temporary.open("x") as stream:
                stream.write(canonical_json(value)+"\n")
                stream.flush();os.fsync(stream.fileno())
            os.replace(temporary,path)
            sync_directory(self.directory,"kestra")
        finally:
            temporary.unlink(missing_ok=True)
