"""Pinned API contract and version guards; only feature values enter the request body."""
import requests
import threading

class PredictionClient:
    def __init__(self,url):
        self.url=url.rstrip('/')
        self._local=threading.local()

    @property
    def session(self):
        if not hasattr(self._local,"session"):
            self._local.session=requests.Session()
        return self._local.session

    def contract(self):
        response=self.session.get(self.url+'/modelo/contrato',timeout=30)
        response.raise_for_status()
        result=response.json()
        if result['fallback']:
            raise ValueError("Production simulation requires a loaded champion")
        return result

    def predict(self,inputs,context,contract,request_id):
        import json
        response=self.session.post(self.url+'/predecir',json=inputs,headers={
            'X-Simulation-Context':json.dumps(context), 'X-Model-Version':contract['version'],
            'X-Model-Run-ID':contract['run_id'],'X-Request-ID':request_id},timeout=30)
        response.raise_for_status()
        value=response.json()
        if value['version_modelo']!=contract['version'] or value['run_id']!=contract['run_id'] or value['fallback']:
            raise ValueError("Unexpected model identity")
        return value
