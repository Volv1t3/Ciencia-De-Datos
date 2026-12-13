from dataclasses import replace
import hashlib
import json
from pathlib import Path
import pandas as pd
import pytest
from retraining.evidence import Evaluation
from retraining.promocion import decide,paired_variation
from registry.transitions import Transitions

@pytest.fixture
def costs(tmp_path):
    rows=[]
    for model,costs,alerts,hits in [('A',[100,110,120,130],[0,1,2,3],[0,0,0,0]),('B',[100,90,120,110],[0,1,2,1],[0,1,0,0])]:
        for fold,cost in enumerate(costs):rows.append({'corrida':model,'pliegue':fold,'k':1,'costo':cost,'eventos':10,'costo_sin_modelo':100,'alertas_por_1000_cv':100,'alertas':alerts[fold],'aciertos':hits[fold]})
    path=tmp_path/'costs.csv';pd.DataFrame(rows).to_csv(path,index=False);return path


def pair():
    a=Evaluation(model_name='ssd',version='5',run_id='r5',cv_model='A',dataset_sha256='a'*64,labels_sha256='b'*64,
      window_start='2019-11-01',window_end='2019-11-30',as_of='2019-12-30',training_end='2019-09-30',
      k=1,rows=30000,exposure_ssd_months=1000.,alerts=20,hits=0,events=10,budget_per_1000=100.,operating_threshold=.7)
    return a,replace(a,version='6',run_id='r6',cv_model='B',alerts=5)


def test_rule_uses_paired_business_spread_and_same_window(costs):
    a,b=pair();decision=decide(a,b,costs)
    assert decision['eligible'] and decision['improvement']==15
    assert decision['required_margin']==pytest.approx(11.547005383792516)
    assert decision['cv']['paired_cost_differences']==[0,20,0,20]
    assert not decide(a,replace(b,alerts=19),costs)['eligible']
    assert not decide(a,replace(b,alerts=30),costs)['eligible']
    with pytest.raises(ValueError,match='window'):decide(a,replace(b,window_end='2019-11-29'),costs)
    with pytest.raises(ValueError,match='labels_sha256'):decide(a,replace(b,labels_sha256='c'*64),costs)
    with pytest.raises(ValueError,match='k'):decide(a,replace(b,k=2),costs)
    with pytest.raises(ValueError,match='mature'):decide(a,replace(b,as_of='2019-11-30'),costs)
    with pytest.raises(ValueError,match='policy'):decide(a,replace(b,policy='fixed_threshold'),costs)


def test_shared_cv_profile_does_not_invent_zero_variability(costs):
    result=paired_variation(costs,'A','A',1)
    assert result['paired_cost_std']==0
    assert result['variability_margin']>0 and result['margin_source']=='champion_cost_std'


def test_strict_boundary_rejects_improvement_equal_to_margin(costs,monkeypatch):
    import retraining.promocion as module
    original=module.paired_variation
    monkeypatch.setattr(module,'paired_variation',lambda *args:{**original(*args),'variability_margin':15.})
    assert not decide(*pair(),costs)['eligible']


class FakeRegistry:
    def __init__(self):self.current='5';self.changes=[];self.lose_ack=False
    def alias(self,name,alias):return self.version(name,self.current)
    def version(self,name,version):return {'version':version,'run_id':'r'+version,'status':'READY'}
    def set_alias(self,name,alias,version):
        self.current=version;self.changes.append(version)
        if self.lose_ack:raise ConnectionError('ack lost')
    def run(self,run_id):
        model='A' if run_id=='r5' else 'B'
        return {'data':{'params':[{'key':'origen','value':model},{'key':'entrenamiento','value':'2018-01-03 a 2019-09-30'}],
          'tags':[{'key':'corrida_cv','value':'cv-'+model}],'metrics':[{'key':'tau_operacion','value':.7},{'key':'presupuesto_alertas_por_1000','value':100.}]}}


def manager(tmp_path,costs):
    client=FakeRegistry()
    service=Transitions(client,tmp_path/'registry',{'csv_sha256':hashlib.sha256(costs.read_bytes()).hexdigest(),'cv_runs':{'A':'cv-A','B':'cv-B'}})
    return client,service


def test_promotion_and_rollback_resolve_live_registry_and_preserve_history(tmp_path,costs):
    client,service=manager(tmp_path,costs)
    champion, challenger = pair()
    promoted=service.promote(replace(champion, operating_threshold=.8),challenger,costs)
    assert client.current=='6' and promoted['previous_version']=='5'
    restored=service.rollback('ssd','champion','6')
    assert client.current=='5' and restored['target_run_id']=='r5'
    events=[json.loads(x) for x in service.journal.read_text().splitlines()]
    assert [e['state'] for e in events]==['prepared','committed','prepared','committed']
    assert client.changes==['6','5']


def test_rejected_and_stale_promotions_never_move_alias(tmp_path,costs):
    client,service=manager(tmp_path,costs);a,b=pair()
    with pytest.raises(ValueError,match='economic'):service.promote(a,replace(b,alerts=30),costs)
    assert client.changes==[]
    client.current='7'
    with pytest.raises(ValueError,match='Alias changed'):service.promote(a,b,costs)
    assert client.changes==[]
    client.current='5'
    with pytest.raises(ValueError,match='serving threshold'):service.promote(a,replace(b,operating_threshold=.8),costs)
    assert client.changes==[]


def test_ambiguous_alias_write_is_confirmed_from_registry(tmp_path,costs):
    client,service=manager(tmp_path,costs);client.lose_ack=True
    result=service.demonstrate('ssd','pset4_rollback_demo_test','6','5')
    assert result['acknowledgement_lost'] and client.current=='6'
    assert json.loads(service.journal.read_text().splitlines()[-1])['state']=='committed'
    with pytest.raises(ValueError,match='isolated'):service.demonstrate('ssd','champion','5','6')


def test_unconfirmed_transition_blocks_writes_until_reconciled(tmp_path,costs,monkeypatch):
    client,service=manager(tmp_path,costs);normal=client.alias;calls=[]
    def unavailable(name,alias):
        calls.append(alias)
        if len(calls)>1:raise ConnectionError('registry read unavailable')
        return normal(name,alias)
    monkeypatch.setattr(client,'alias',unavailable)
    with pytest.raises(ConnectionError):service.demonstrate('ssd','pset4_rollback_demo_test','6','5')
    monkeypatch.setattr(client,'alias',normal)
    with pytest.raises(ValueError,match='Reconcile'):service.demonstrate('ssd','pset4_rollback_demo_test','5','6')
    assert service.reconcile('ssd','pset4_rollback_demo_test')['state']=='committed'
    service.rollback('ssd','pset4_rollback_demo_test','6')
    assert client.current=='5'


def test_evaluator_builds_shared_label_identity_from_real_fixture(costs):
    from retraining.evaluacion import evaluate_scores
    import os
    fixture=Path(__file__).parent/'fixtures/labeled_histories.parquet'
    frame=pd.read_parquet(fixture);frame['score']=.5
    config=Path(os.getenv('REGISTRY_CONFIG_DIR',str(Path(__file__).parents[1]/'src/res/config/registry')))
    metadata={'model_name':'ssd-failure-modelo','version':'5','run_id':'ee39486d8f394a31898a059488f704eb',
      'cv_model':'xgboost_optimizado','dataset_sha256':hashlib.sha256(fixture.read_bytes()).hexdigest(),
      'window_start':'2019-11-01','window_end':'2019-11-30','as_of':'2019-12-30','training_end':'2019-09-30'}
    a=evaluate_scores(frame,metadata,20,config/'costo_por_pliegue.csv')
    b=evaluate_scores(frame.iloc[::-1],metadata,20,config/'costo_por_pliegue.csv')
    assert a.labels_sha256==b.labels_sha256 and a.cost==b.cost
    assert a.rows==len(frame) and a.events==16
    assert Evaluation.from_dict(a.to_dict())==a
    with pytest.raises(ValueError,match='Duplicate'):evaluate_scores(pd.concat([frame,frame.iloc[:1]]),metadata,20,config/'costo_por_pliegue.csv')


def test_cv_summary_cli_is_read_only_and_uses_configured_resource(costs,monkeypatch,capsys):
    import sys
    import registry.cli as cli
    costs.rename(costs.parent/'costo_por_pliegue.csv')
    monkeypatch.setenv('REGISTRY_CONFIG_DIR',str(costs.parent))
    monkeypatch.setattr(sys,'argv',['registry','cv-summary','--champion-model','A','--challenger-model','B','--k','1'])
    monkeypatch.setattr(cli,'Client',lambda *args:pytest.fail('read-only summary must not access registry'))
    cli.main()
    assert json.loads(capsys.readouterr().out)['paired_cost_std']==pytest.approx(11.547005383792516)


def test_live_demo_refuses_production_alias_before_any_network_call(monkeypatch):
    import sys
    import registry.demonstrate_rollback as demo
    monkeypatch.setattr(sys,'argv',['demo','--alias','champion','--api-url','http://unused','--container','unused'])
    monkeypatch.setattr(demo,'Client',lambda *args:pytest.fail('production alias must be rejected before registry access'))
    with pytest.raises(ValueError,match='isolated'):demo.main()
