"""Bounded labels: only signature fields, never incoming arbitrary names or values."""
from prometheus_client import Counter
REJECTED=Counter('pset4_input_rejections_total','Rejected fields by contract reason',['feature','reason'])

def observe_errors(errors, columns):
    known=set(columns)
    for error in errors:
        field=error.get('loc',('unknown',))[0]
        field=field if field in known else 'extra_or_metadata'
        kind=error['type']
        reason=('missing' if kind=='missing' else 'range' if kind in ('greater_than_equal','less_than_equal','finite_number') else 'category' if kind in ('literal_error','enum') else 'type_or_contract')
        REJECTED.labels(field,reason).inc()
