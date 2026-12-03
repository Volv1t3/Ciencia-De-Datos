"""Immutable comparison contract; cost is recomputed from auditable counts."""
from dataclasses import dataclass,asdict
from datetime import date,timedelta
import math
import re

@dataclass(frozen=True)
class Evaluation:
    model_name: str
    version: str
    run_id: str
    cv_model: str
    dataset_sha256: str
    labels_sha256: str
    window_start: str
    window_end: str
    as_of: str
    training_end: str
    k: int
    rows: int
    exposure_ssd_months: float
    alerts: int
    hits: int
    events: int
    budget_per_1000: float
    operating_threshold: float | None
    policy: str = 'pset3_cv_alert_budget'

    def validate(self) -> None:
        if not all(re.fullmatch('[0-9a-f]{64}',v) for v in (self.dataset_sha256,self.labels_sha256)):raise ValueError('Invalid evaluation dataset/label hash')
        if self.policy!='pset3_cv_alert_budget':raise ValueError('CV costs were measured with alert-budget policy')
        if type(self.k) is not int or not 1<=self.k<=50:raise ValueError('Specify a business k in 1..50')
        if any(type(v) is not int or v<0 for v in (self.rows,self.alerts,self.hits,self.events)):raise ValueError('Invalid counts')
        if self.rows==0 or self.alerts>self.rows or self.events>self.rows or self.hits>min(self.alerts,self.events):raise ValueError('Inconsistent event counts')
        if not math.isfinite(self.exposure_ssd_months) or self.exposure_ssd_months<=0:raise ValueError('Invalid exposure')
        if not math.isclose(self.exposure_ssd_months,self.rows/30,rel_tol=1e-12):raise ValueError('Exposure must equal unique labeled SSD-days / 30')
        if not math.isfinite(self.budget_per_1000) or self.budget_per_1000<0:raise ValueError('Invalid budget')
        if self.alerts*1000/self.exposure_ssd_months>self.budget_per_1000+1e-8:raise ValueError('Alert rate exceeds evaluated CV budget')
        if self.operating_threshold is not None and (not math.isfinite(self.operating_threshold) or not 0<=self.operating_threshold<=1):raise ValueError('Invalid serving threshold')
        start,end=date.fromisoformat(self.window_start),date.fromisoformat(self.window_end)
        if start>end or date.fromisoformat(self.as_of)<end+timedelta(days=30):raise ValueError('Evaluation window is not mature')
        if start<=date.fromisoformat(self.training_end)+timedelta(days=30):raise ValueError('Evaluation overlaps training/embargo')
        if not self.version or not self.run_id or not self.model_name:raise ValueError('Missing registry identity')

    @property
    def cost(self) -> float:
        return 1000*((self.alerts-self.hits)+self.k*(self.events-self.hits))/self.exposure_ssd_months

    def to_dict(self) -> dict:return {**asdict(self),'cost_per_1000_ssd_months':self.cost}

    @classmethod
    def from_dict(cls, value: dict) -> "Evaluation":
        raw={k:v for k,v in value.items() if k!='cost_per_1000_ssd_months'}
        evidence=cls(**raw);evidence.validate()
        if 'cost_per_1000_ssd_months' in value and not math.isclose(value['cost_per_1000_ssd_months'],evidence.cost,rel_tol=1e-12):raise ValueError('Cost/count mismatch')
        return evidence
