"""Feature-specific thresholds. Calibration is independent of the evaluation batch."""
import math
import re

# SMART counters that only grow with use (R_9 power-on hours, R_173 wear, R_12 power cycles).
# Evidence: docs/evidencia/r9_r173_diagnosis.md (100 % of paired SSDs non-decreasing).
DEFAULT_CUMULATIVE_COUNTERS = ('9', '173', '12')


def thresholds(name: str,config: dict) -> dict:
    override=config.get('feature_thresholds',{}).get(name,{})
    warning=override.get('warning',config.get('psi_warning',config['psi_alert']))
    alert=override.get('alert',config['psi_alert'])
    if not all(isinstance(v,(int,float)) and math.isfinite(v) and v>=0 for v in (warning,alert)) or warning>alert:
        raise ValueError(f'Invalid PSI warning/alert thresholds for {name}')
    return {'warning':float(warning),'alert':float(alert),
            'source':'calibrated_feature' if override else 'uncalibrated_default'}


def feature_group(name: str,config: dict | None = None) -> str:
    """coverage: observation counts/validity flags (data quality, not drift).
    cumulative_level: accumulated level of a monotone counter and its rolling means. Against a
    fixed training reference its PSI grows with calendar time even without anomalies; its rate of
    change (`_MEAN_SHIFT_*`) stays in the ordinary drift policy."""
    if '_COUNT_' in name or '_VALID_' in name:return 'coverage'
    if name=='DAYS_SINCE_FIRST_SEEN':return 'calendar_age'
    counters=(config or {}).get('cumulative_counters',DEFAULT_CUMULATIVE_COUNTERS)
    if re.fullmatch(rf"R_({'|'.join(map(re.escape,map(str,counters)))})(_MEAN_(7|14|30)D)?",name):
        return 'cumulative_level'
    return 'sensor'
