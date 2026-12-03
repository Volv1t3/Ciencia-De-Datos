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
