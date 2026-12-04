import pytest
from monitoreo.assessment import assess

CONFIG={'min_batch_rows':100,'min_reference_rows':500,'psi_warning':.10,'psi_alert':.25,
 'cv_std_multiplier':2,'min_events':20,'window':'one_batch','severity':'alta','receiver':'team'}
CV={'mean':.02,'std':.019,'same_window':False}


def test_moderate_shift_is_a_warning_and_does_not_request_retraining():
    report=assess({'age':{'psi':.15}},None,CV,1000,2048,CONFIG)
    assert len(report['alerts'])==1
    warning=report['alerts'][0]
    assert warning['level']=='warning' and warning['threshold']==.10
    assert warning['retraining_candidate'] is False
    assert report['warning_features']==['age'] and report['high_drift_features']==[]


def test_thresholds_are_evaluated_per_feature_not_cross_feature_maximum():
    config={**CONFIG,'feature_thresholds':{
      'age':{'warning':3.2,'alert':4.0},'count':{'warning':11.0,'alert':12.0}}}
    report=assess({'age':{'psi':6.83},'count':{'psi':10.97}},None,CV,1000,2048,config)
    assert [a['feature'] for a in report['alerts']]==['age']
    assert report['alerts'][0]['threshold']==4.0
    assert report['high_drift_features']==['age']


def test_warning_support_and_threshold_order_are_checked():
    report=assess({'age':{'psi':.15}},None,CV,2,2048,CONFIG)
    assert report['alerts']==[]
    with pytest.raises(ValueError):
        assess({'age':{'psi':1}},None,CV,1000,2048,{**CONFIG,'feature_thresholds':{'age':{'warning':.3,'alert':.2}}})


def test_coverage_alert_is_routed_to_data_quality_not_training():
    report=assess({'R_180_PREV_COUNT_7D':{'psi':10.97}},None,CV,1000,2048,CONFIG)
    assert report['alerts'][0]['level']=='alert'
    assert report['alerts'][0]['feature_group']=='coverage'
    assert report['alerts'][0]['retraining_candidate'] is False


def test_calendar_age_adjustment_removes_elapsed_days_but_keeps_an_extra_year():
    from monitoreo.calibration import calendar_age
    from monitoreo.deriva import reference,compare
    values=list(range(100,1100))
    original=reference(calendar_age(values,['2019-01-01']*1000))
    clean=compare(original,calendar_age([v+304 for v in values],['2019-11-01']*1000))
    altered=compare(original,calendar_age([v+304+365 for v in values],['2019-11-01']*1000))
    assert clean['psi']==0 and altered['psi']>.25
    with pytest.raises(ValueError):calendar_age(values,['2019-01-01'])


def test_calibration_freezes_features_excludes_embargo_and_refuses_failed_validation():
    import pandas as pd
    from monitoreo.calibration import build,validate_binding
    from monitoreo.deriva import reference
    data=[]
    dates=list(pd.date_range('2019-01-01',periods=20,freq='4D'))+list(pd.date_range('2019-08-01',periods=5,freq='4D'))
    for i,day in enumerate(dates):
        age=(day-pd.Timestamp('2018-01-01')).days
        data.extend({'OBSERVATION_DATE':day,'CONTROL_WINDOW':i,'DAYS_SINCE_FIRST_SEEN':age,'sensor':x%10} for x in range(100))
    ref={'version':'5','run_id':'r','query_sha256':'q','features':{
      'DAYS_SINCE_FIRST_SEEN':reference([365]*500),'sensor':reference(list(range(10))*50)}}
    metadata={'reference_query_sha256':'q','reference_observation_dates':['2019-01-01']*500}
    result=build(pd.DataFrame(data),ref,metadata)
    assert result['status']=='validated' and result['fit_windows']==20 and result['validation_windows']==5
    assert result['replay_used_for_fit'] is False
    assert validate_binding(result,ref)==result
    with pytest.raises(ValueError):validate_binding({**result,'run_id':'wrong'},ref)
    with pytest.raises(ValueError):validate_binding({**result,'status':'validation_failed'},ref)
    data[-1]['OBSERVATION_DATE']=pd.Timestamp('2019-07-01')
    with pytest.raises(ValueError,match='embargo'):build(pd.DataFrame(data),ref,metadata)


def test_failed_full_candidate_can_only_enable_explicitly_validated_features():
    from monitoreo.calibration import select_validated_features,validate_binding
    candidate={'version':'5','run_id':'r','query_sha256':'q','status':'validation_failed','calibration_id':'parent',
      'feature_thresholds':{'age':{'warning':.1,'alert':.25},'sensor':{'warning':.1,'alert':.25}},
      'validation':[{'high_features':['sensor']}]}
    selected=select_validated_features(candidate,['age'])
    assert selected['status']=='partially_validated' and list(selected['feature_thresholds'])==['age']
    ref={'version':'5','run_id':'r','query_sha256':'q','features':{'age':{},'sensor':{}}}
    assert validate_binding(selected,ref)==selected
    with pytest.raises(ValueError):select_validated_features(candidate,['sensor'])


def test_runtime_partial_calibration_changes_age_decision_not_raw_evidence():
    from monitoreo.calibration import apply
    from monitoreo.deriva import reference
    artifact={'age_reference':reference([0.]*500),'feature_thresholds':{'DAYS_SINCE_FIRST_SEEN':{'warning':.1,'alert':.25}}}
    features={'DAYS_SINCE_FIRST_SEEN':{'psi':3.0},'sensor':{'psi':.05}}
    result=apply(features,[{'DAYS_SINCE_FIRST_SEEN':304.}]*500,['2018-11-01']*500,artifact)
    assert result['DAYS_SINCE_FIRST_SEEN']['psi']==3.0
    assert result['DAYS_SINCE_FIRST_SEEN']['decision_psi']==0
    assert result['sensor']==features['sensor'] and 'decision_psi' not in features['DAYS_SINCE_FIRST_SEEN']


def test_uncalibrated_high_alert_cannot_request_retraining():
    report=assess({'R_5':{'psi':8.}},None,CV,1000,2048,CONFIG)
    assert report['alerts'][0]['level']=='alert' and report['alerts'][0]['retraining_candidate'] is False
    calibrated={**CONFIG,'feature_thresholds':{'R_5':{'warning':.1,'alert':.25}}}
    report=assess({'R_5':{'psi':8.}},None,CV,1000,2048,calibrated)
    assert report['alerts'][0]['retraining_candidate'] is True


def test_accumulated_counter_level_is_capped_at_warning_but_its_rate_still_alerts():
    from monitoreo.psi_policy import feature_group
    assert [feature_group(n) for n in ('R_9','R_9_MEAN_30D','R_173_MEAN_7D','R_12')]==['cumulative_level']*4
    assert feature_group('R_9_MEAN_SHIFT_7D')=='sensor' and feature_group('R_9_PREV_COUNT_7D')=='coverage'
    assert feature_group('R_198')=='sensor'
    report=assess({'R_9':{'psi':1.5},'R_173_MEAN_30D':{'psi':.7},'R_9_MEAN_SHIFT_7D':{'psi':.6}},None,CV,1000,2048,CONFIG)
    assert report['high_drift_features']==['R_9_MEAN_SHIFT_7D']
    assert report['cumulative_level_features']==['R_9','R_173_MEAN_30D']
    level={a['feature']:a for a in report['alerts']}
    assert level['R_9']['level']=='warning' and level['R_9']['severity']=='baja'
    assert level['R_9']['raw_train_psi']==1.5 and level['R_9']['retraining_candidate'] is False
    assert level['R_9_MEAN_SHIFT_7D']['level']=='alert'


def test_only_cumulative_levels_and_coverage_keep_a_batch_out_of_data_drift():
    report=assess({'R_9':{'psi':1.5},'R_180_PREV_COUNT_7D':{'psi':10.97}},None,CV,1000,2048,CONFIG)
    assert report['high_drift_features']==[] and report['coverage_alert_features']==['R_180_PREV_COUNT_7D']
    assert report['diagnosis']=='performance_unknown'
    coverage=[a for a in report['alerts'] if a['feature']=='R_180_PREV_COUNT_7D'][0]
    assert coverage['level']=='alert' and coverage['alert_type']=='calidad_datos' and coverage['metric']=='psi'
    # The counter list is configuration, not hard-coded policy
    report=assess({'R_9':{'psi':1.5}},None,CV,1000,2048,{**CONFIG,'cumulative_counters':[]})
    assert report['high_drift_features']==['R_9']
