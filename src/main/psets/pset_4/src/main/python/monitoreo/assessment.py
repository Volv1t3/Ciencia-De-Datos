"""Alerts require support. Undefined or incompatible CV comparisons remain unknown."""
from monitoreo.psi_policy import thresholds,feature_group

def assess(features, performance, cv, rows, reference_rows, config):
    supported=rows>=config['min_batch_rows'] and reference_rows>=config['min_reference_rows']
    policy={name:thresholds(name,config) for name in features}
    value=lambda name:features[name].get('decision_psi',features[name]['psi'])
    changed=[name for name in features if value(name)>policy[name]['alert']] if supported else []
    warnings=[name for name in features if policy[name]['warning']<value(name)<=policy[name]['alert']] if supported else []
    metric=performance.get('pr_auc_evento') if performance else None
    method=cv.get('threshold_method','mean_minus_std')
    limit=(cv.get('lower_quantile') if method=='empirical_oof_lower_quantile'
           else cv['mean']-config['cv_std_multiplier']*cv['std'])
    # Current event metric is cumulative; CV has two-month validation windows.
    # Never silently claim same-window comparison.
    comparable=bool(cv.get('same_window')) and performance and performance.get('eventos',0)>=config['min_events'] and limit is not None and limit>0 and metric is not None
    fallen=metric<limit if comparable else None
    diagnosis=('data_drift_with_impact' if fallen else 'data_drift_impact_unknown' if fallen is None else 'data_drift_without_impact') if changed else ('possible_concept_drift' if fallen else 'performance_unknown' if fallen is None else 'stable')
    action={'possible_concept_drift':'Revisar labels y modelo antes de evaluar reentrenamiento',
            'data_drift_with_impact':'Revisar fuente y calidad, evaluar reentrenamiento',
            'data_drift_without_impact':'Revisar fuente y vigilar desempeño',
            'data_drift_impact_unknown':'Revisar fuente, esperar evidencia de desempeño comparable'}.get(diagnosis,'Esperar labels y soporte comparable' if fallen is None else 'Continuar monitoreo')
    alerts=[]
    for name in changed+warnings:
        high=name in changed
        group=feature_group(name)
        alerts.append({'metric':'psi','feature':name,'value':value(name),
          'raw_train_psi':features[name]['psi'],'threshold':policy[name]['alert' if high else 'warning'],
          'warning_threshold':policy[name]['warning'],'alert_threshold':policy[name]['alert'],
          'threshold_source':policy[name]['source'],'level':'alert' if high else 'warning',
          'window':config['window'],'severity':config['severity'] if high else 'baja',
          'receiver':config['receiver'],'feature_group':group,
          'retraining_candidate':bool(high and group!='coverage' and policy[name]['source']=='calibrated_feature'),
          'action':('Revisar cobertura de observaciones y ventanas antes de evaluar el modelo' if group=='coverage'
                    else action if high else 'Vigilar variación moderada de la feature, sin solicitar reentrenamiento')})
    if fallen:alerts.append({'metric':'pr_auc_evento','value':metric,'threshold':limit,'window':'same_as_cv','severity':config['severity'],'receiver':config['receiver'],'action':action})
    return {'warning_features':warnings,'high_drift_features':changed,'feature_thresholds':policy,
            'retraining_candidates':[a.get('feature') for a in alerts if a.get('retraining_candidate')],
            'support_sufficient':supported,'diagnosis':diagnosis,'action':action,'alerts':alerts,
            'cv_mean':cv['mean'],'cv_std':cv['std'],'cv_lower_bound':limit,'cv_comparable':bool(comparable),
            'cv_threshold_method':method,
            'cv_comparison_reason':'matched' if comparable else 'window_support_or_nonpositive_bound'}
