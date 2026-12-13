"""MLflow REST metadata adapter; weights are loaded only by the API."""
import requests

class Client:
    def __init__(self,url):
        self.url=url.rstrip('/')+'/api/2.0/mlflow';self.session=requests.Session()

    def alias(self,name,alias):
        r=self.session.get(self.url+'/registered-models/alias',params={'name':name,'alias':alias},timeout=20)
        if r.status_code==404:return None
        r.raise_for_status();return r.json()['model_version']

    def version(self,name,version):
        r=self.session.get(self.url+'/model-versions/get',params={'name':name,'version':str(version)},timeout=20)
        r.raise_for_status();return r.json()['model_version']

    def run(self,run_id):
        r=self.session.get(self.url+'/runs/get',params={'run_id':run_id},timeout=20)
        r.raise_for_status();return r.json()['run']

    def set_alias(self,name,alias,version):
        r=self.session.post(self.url+'/registered-models/alias',json={'name':name,'alias':alias,'version':str(version)},timeout=20)
        r.raise_for_status()


class SDKClient:
    """Mismo contrato que Client, con soporte de MLflow SQLite para entrenamiento y CI."""

    def __init__(self, client):
        self.client = client

    @staticmethod
    def _version(version):
        return {'version': str(version.version), 'run_id': version.run_id, 'status': version.status}

    def alias(self, name, alias):
        aliases = self.client.get_registered_model(name).aliases
        return self.version(name, aliases[alias]) if alias in aliases else None

    def version(self, name, version):
        return self._version(self.client.get_model_version(name, version))

    def run(self, run_id):
        data = self.client.get_run(run_id).data
        return {'data': {key: [{'key': k, 'value': v} for k, v in getattr(data, key).items()]
                         for key in ('params', 'metrics', 'tags')}}

    def set_alias(self, name, alias, version):
        self.client.set_registered_model_alias(name, alias, version)
