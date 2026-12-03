"""Read-only durable snapshots. At most one explicitly selected simulation is exported."""
import json
import os
from pathlib import Path
from prometheus_client import REGISTRY,start_http_server
from prometheus_client.core import GaugeMetricFamily
import time

class Collector:
    def collect(self):
        root=Path(os.getenv('SIMULATIONS_DIR','/workspace/simulations'))
        identity=os.getenv('MONITORING_SIMULATION_ID','pset4_nov2019')
        import re
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,80}',identity):
            raise ValueError('Invalid simulation id')
        directory=root/identity
        definitions={
          'cv_lower_bound':('cv_lower_bound',[]),'failure_events':(None,[]),'cv_mean':('cv_mean',[]),'cv_std':('cv_std',[]),'cv_comparable':('cv_comparable',[]),
          'negative_decision_rate':('negative_decision_rate',[]),
          'rows':('rows',[]),'decision_rate':('positive_decision_rate',[]),
          'latency_p50_ms':('latency_p50_ms',[]),'latency_p95_ms':('latency_p95_ms',[]),
          'alerts':(None,[]),'warning_count':(None,[]),'high_alert_count':(None,[]),'psi':(None,['feature']),
          'decision_psi':(None,['feature']),'psi_warning_threshold':(None,['feature']),'psi_alert_threshold':(None,['feature']),
          'missing_fraction':(None,['feature']),'outside_reference_range_fraction':(None,['feature']),
          'unknown_fraction':(None,['feature']),'ks_pvalue':(None,['feature']),
          'business_cv_mean':(None,['k']),'business_cv_std':(None,['k']),
          'score_bin_count':(None,['bin']), 'pr_auc_evento':(None,[]),'business_cost':(None,['k'])}
        metrics={name:GaugeMetricFamily('pset4_batch_'+name,name,labels=['simulation','scenario','batch']+extra) for name,(_,extra) in definitions.items()}
        for path in sorted(directory.glob('monitoring_*.json')):
            match=re.fullmatch(r'monitoring_(clean|drift)_([1-8])',path.stem)
            if match is None:continue
            scenario,batch=match.groups()
            d=json.loads(path.read_text());labels=[identity,scenario,batch]
            for name,(key,_) in definitions.items():
                if key and d.get(key) is not None:metrics[name].add_metric(labels,d[key])
            metrics['alerts'].add_metric(labels,len(d['alerts']))
            metrics['warning_count'].add_metric(labels,sum(a.get('level')=='warning' for a in d['alerts']))
            metrics['high_alert_count'].add_metric(labels,sum(a.get('level','alert')=='alert' for a in d['alerts']))
            for feature,limits in d.get('feature_thresholds',{}).items():
                metrics['psi_warning_threshold'].add_metric(labels+[feature],limits['warning'])
                metrics['psi_alert_threshold'].add_metric(labels+[feature],limits['alert'])
            for feature,values in d['features'].items():
                metrics['decision_psi'].add_metric(labels+[feature],values.get('decision_psi',values['psi']))
                for name in ('psi','missing_fraction','outside_reference_range_fraction','unknown_fraction'):
                    if values.get(name) is not None:metrics[name].add_metric(labels+[feature],values[name])
                if values.get('pvalue') is not None:metrics['ks_pvalue'].add_metric(labels+[feature],values['pvalue'])
            for i,value in enumerate(d['score_histogram']):metrics['score_bin_count'].add_metric(labels+[str(i)],value)
            for row in (d.get('business_cv_reference') or {}).get('champion_cost_reference',[]):
                k=str(int(row['k']))
                metrics['business_cv_mean'].add_metric(labels+[k],row['costo_media'])
                metrics['business_cv_std'].add_metric(labels+[k],row['costo_std'])
            performance=d.get('mature_performance') or {}
            if performance.get('eventos') is not None:metrics['failure_events'].add_metric(labels,performance['eventos'])
            if performance.get('pr_auc_evento') is not None:metrics['pr_auc_evento'].add_metric(labels,performance['pr_auc_evento'])
            for k,value in performance.get('cost_by_k',{}).items():metrics['business_cost'].add_metric(labels+[k],value)
        yield from metrics.values()
        from monitoreo.events import event_metrics
        yield from event_metrics(directory,identity)

if __name__=='__main__':
    REGISTRY.register(Collector());start_http_server(int(os.getenv('MONITORING_PORT','9108')))
    while True:time.sleep(30)
