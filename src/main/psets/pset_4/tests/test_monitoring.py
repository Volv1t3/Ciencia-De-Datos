import numpy as np
from monitoreo.deriva import reference,compare
from monitoreo.assessment import assess

CONFIG={'min_batch_rows':100,'min_reference_rows':500,'psi_alert':.25,'cv_std_multiplier':2,'min_events':20,'window':'one_batch','severity':'high','receiver':'team'}

def test_clean_control_and_exact_age_shift():
    values=np.arange(1000,dtype=float)
    ref=reference(values)
    assert compare(ref,values)['psi']==0
    changed=compare(ref,values+365)
    assert changed['psi']>.25 and changed['pvalue']<.05
    cv={'mean':.02,'std':.019,'same_window':False}
    clean=assess({'age':compare(ref,values)},None,cv,1000,1000,CONFIG)
    drift=assess({'age':changed},None,cv,1000,1000,CONFIG)
    assert not clean['alerts'] and len(drift['alerts'])==1
    assert not drift['cv_comparable']
    assert drift['diagnosis']=='data_drift_impact_unknown'

def test_missing_constant_and_unknown_categories():
    assert compare(reference([1.]*500),[None]*100)['missing_fraction']==1
    categorical=compare(reference(['a']*500+['b']*500,True),['z']*100)
    assert categorical['unknown_fraction']==1 and categorical['psi']>.25
    assert categorical['pvalue'] < .05
    assert compare(reference(['a']*500+['b']*500,True),['z'])['pvalue'] is None

def test_small_samples_do_not_generate_unsupported_drift_alerts():
    d=assess({'age':{'psi':9}},None,{'mean':.02,'std':.019,'same_window':False},2,2048,CONFIG)
    assert not d['support_sufficient'] and not d['alerts']

def test_concept_drift_requires_same_window_positive_bound_and_events():
    cv={'mean':.4,'std':.05,'same_window':True}
    d=assess({}, {'pr_auc_evento':.1,'eventos':100},cv,1000,1000,CONFIG)
    assert d['diagnosis']=='possible_concept_drift' and d['alerts']

def test_api_rejected_quality_labels_are_bounded():
    from api.metrics.quality import REJECTED,observe_errors
    observe_errors([{'loc':('untrusted_random_name',),'type':'extra_forbidden'},
                    {'loc':('R_198',),'type':'missing'}],['R_198'])
    assert REJECTED.labels('extra_or_metadata','type_or_contract')._value.get()>=1
    assert REJECTED.labels('R_198','missing')._value.get()>=1

def test_exporter_reads_durable_batch_without_snowflake(tmp_path,monkeypatch):
    from simulacion.storage import Store
    from monitoreo.exporter import Collector
    monkeypatch.setenv('SIMULATIONS_DIR',str(tmp_path));monkeypatch.setenv('MONITORING_SIMULATION_ID','test')
    store=Store(tmp_path,'test')
    store.write('monitoring_clean_1.json',{'rows':100,'positive_decision_rate':.2,'negative_decision_rate':.8,
      'latency_p50_ms':1,'latency_p95_ms':2,'cv_mean':.2,'cv_std':.1,'cv_comparable':False,
      'features':{'age':{'psi':.1,'missing_fraction':0,'unknown_fraction':0,'outside_reference_range_fraction':0,'pvalue':.5}},
      'alerts':[],'score_histogram':[10]*10,'mature_performance':None,
      'business_cv_reference':{'champion_cost_reference':[{'k':1.,'costo_media':2.,'costo_std':1.}]}})
    store.write('monitoring_cv_windows.json',{'source':'pending_calibration'})
    store.write('monitoring_evidence.json',{'reports':[]})
    metrics=list(Collector().collect())
    assert any(m.name=='pset4_batch_psi' and m.samples[0].value==.1 for m in metrics)
    assert any(m.name=='pset4_batch_business_cv_mean' and m.samples[0].value==2. for m in metrics)


def test_alert_log_retains_action_and_recipient():
    import json,logging
    from operational.logging import JsonFormatter
    event=logging.LogRecord('pset4.kestra.monitoring',logging.WARNING,'',1,'monitoring_alert',(),None)
    event.alert={'metric':'psi','threshold':.25,'receiver':'team','action':'review'}
    assert json.loads(JsonFormatter('kestra').format(event))['alert']==event.alert


def test_oof_reference_uses_matching_prefixes_without_final_model(tmp_path,monkeypatch):
    import pandas as pd
    from monitoreo.cv_windows import build_reference
    days=pd.date_range('2019-02-01','2019-02-28')
    frame=pd.DataFrame({'SSD_KEY':['disk']*len(days),'OBSERVATION_DATE':days,
      'TARGET_30D':[1]*len(days),'DAYS_TO_FAILURE':[(pd.Timestamp('2019-03-01')-d).days for d in days],
      'score':[.8]*len(days),'pliegue':[0]*len(days)})
    manifest={'config':{'disk_limit':1,'contract':{'run_id':'ee39486d8f394a31898a059488f704eb'}},
      'batches':[{'batch_id':1,'end':'2019-11-04'},{'batch_id':8,'end':'2019-11-30'}]}
    result=build_reference(frame,manifest,{'run_id':'01d872ac943c4a82803021a442e6a852'},min_events=1)
    assert result['windows']['1']['days']==4
    assert result['windows']['1']['windows'][0]['rows']==4
    assert result['windows']['1']['windows'][0]['events']==1
    assert result['windows']['8']['windows']==[]  # February has no 30-day prefix.
    assert not result['windows']['1']['reference_support_sufficient']
    assert result['windows']['1']['lower_quantile'] is None
    import pytest
    with pytest.raises(ValueError):build_reference(frame,manifest,{'run_id':'final_model_scores'})


def test_empirical_cv_threshold_preserves_original_distribution_and_rejects_mismatch():
    from monitoreo.cv_windows import select_window
    import pytest
    manifest={'config':{'disk_limit':2048,'contract':{'run_id':'model'}},'batches':[{'end':'2019-11-04'}]}
    ref={'model_run_id':'model','disk_limit':2048,'scope':'cumulative_mature_prefix','source':'dated_pset3_oof','warning':'provisional',
      'windows':{'1':{'mean':.2,'std':.19,'lower_quantile':.04,'reference_support_sufficient':True,'days':4}}}
    cv=select_window(ref,manifest,1,{'mean':.02,'std':.019})
    result=assess({}, {'pr_auc_evento':.01,'eventos':100},cv,1000,2048,CONFIG)
    assert result['cv_lower_bound']==.04 and result['diagnosis']=='possible_concept_drift'
    assert cv['original_cv_mean']==.02 and cv['original_cv_std']==.019
    manifest['config']['disk_limit']=2
    with pytest.raises(ValueError):select_window(ref,manifest,1,{'mean':.02,'std':.019})


def test_oof_import_publishes_frozen_reference_without_overwrite(tmp_path,monkeypatch):
    import pandas as pd,json,sys
    import pytest
    from monitoreo.cv_windows import main
    days=pd.date_range('2019-02-01','2019-02-28')
    data=pd.DataFrame({'SSD_KEY':['disk']*28,'OBSERVATION_DATE':days,'TARGET_30D':[1]*28,
      'DAYS_TO_FAILURE':[(pd.Timestamp('2019-03-01')-d).days for d in days],'score':[.8]*28,'pliegue':[0]*28})
    parquet=tmp_path/'oof.parquet';data.to_parquet(parquet)
    metadata=tmp_path/'oof.json';metadata.write_text(json.dumps({'run_id':'01d872ac943c4a82803021a442e6a852'}))
    (tmp_path/'manifest.json').write_text(json.dumps({'config':{'disk_limit':1,'contract':{'run_id':'ee39486d8f394a31898a059488f704eb'}},'batches':[{'batch_id':1,'end':'2019-11-04'}]}))
    output=tmp_path/'monitoring_cv_windows.json'
    monkeypatch.setattr(sys,'argv',['cv_windows','--oof',str(parquet),'--metadata',str(metadata),
      '--simulation-dir',str(tmp_path),'--output',str(output),'--min-events','1'])
    main();original=output.read_bytes()
    assert json.loads(original)['windows']['1']['windows'][0]['rows']==4
    with pytest.raises(FileExistsError):main()
    assert output.read_bytes()==original
    assert not list(tmp_path.glob('.cv-reference-*'))


def test_csv_oof_reader_accepts_predictions_but_rejects_cost_aggregates(tmp_path):
    from monitoreo.cv_windows import read_oof
    import pytest
    predictions=tmp_path/'predictions.csv'
    predictions.write_text('SSD_KEY,OBSERVATION_DATE,DAYS_TO_FAILURE,TARGET_30D,score,pliegue\n0001,2019-02-01,20,1,0.8,0\n')
    frame=read_oof(predictions)
    assert frame.SSD_KEY.iloc[0]=='0001' and frame.score.iloc[0]==.8
    aggregate=tmp_path/'cost.csv';aggregate.write_text('corrida,pliegue,k,costo\nxgboost_optimizado,0,1,3.4\n')
    with pytest.raises(ValueError,match='not dated OOF'):read_oof(aggregate)
