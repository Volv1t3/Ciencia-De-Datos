"""Train-frozen bins, explicit missing bucket and bounded statistical support."""
import numpy as np
from scipy.stats import ks_2samp, chi2_contingency


def distribution(values, edges):
    values=np.asarray(values,dtype=float)
    finite=np.isfinite(values)
    counts=np.r_[np.histogram(values[finite],bins=edges)[0],(~finite).sum()].astype(float)
    return (counts+0.5)/(counts.sum()+0.5*len(counts))


def reference(values, categorical=False):
    if categorical:
        return {'kind':'categorical','values':list(values)}
    a=np.asarray([np.nan if v is None else v for v in values],dtype=float)
    finite=a[np.isfinite(a)]
    cuts=np.unique(np.quantile(finite,np.linspace(0,1,11)[1:-1])).tolist() if len(finite) else []
    return {'kind':'numeric','cuts':cuts,'values':[None if not np.isfinite(v) else float(v) for v in a]}


def compare(baseline, values):
    old=baseline['values']
    if baseline['kind']=='categorical':
        categories=sorted({str(v) for v in old if v is not None})
        def count(v):
            labels=[str(x) if x is not None else '__missing__' for x in v]
            return np.array([labels.count(k) for k in categories+['__missing__']]+[sum(x not in categories+['__missing__'] for x in labels)],float)
        a,b=count(old),count(values)
        p=(a+.5)/(sum(a)+.5*len(a));q=(b+.5)/(sum(b)+.5*len(b))
        valid=(a+b)>0
        table=np.array([a[valid],b[valid]])
        # Sparse expected cells invalidate the chi-square approximation.
        test=chi2_contingency(table,correction=False) if valid.sum()>1 and table.sum(axis=1).min()>0 else None
        pvalue=float(test.pvalue) if test and (test.expected_freq>=5).all() else None
        return {'psi':float(np.sum((q-p)*np.log(q/p))),'test':'chi2','pvalue':pvalue,
                'missing_fraction':sum(v is None for v in values)/len(values),
                'unknown_fraction':sum(v is not None and str(v) not in categories for v in values)/len(values)}
    edges=np.r_[-np.inf,baseline['cuts'],np.inf]
    a=np.asarray(old,dtype=float);b=np.asarray(values,dtype=float)
    p=distribution(a,edges);q=distribution(b,edges)
    af=a[np.isfinite(a)];bf=b[np.isfinite(b)]
    test=ks_2samp(af,bf) if len(af) and len(bf) else None
    return {'psi':float(np.sum((q-p)*np.log(q/p))),'test':'ks',
            'pvalue':float(test.pvalue) if test else None,
            'ks_statistic':float(test.statistic) if test else None,
            'missing_fraction':float((~np.isfinite(b)).mean()),'unknown_fraction':0.0}
