"""Feature-specific thresholds. Calibration is independent of the evaluation batch."""
import math


def thresholds(name: str,config: dict) -> dict:
    override=config.get('feature_thresholds',{}).get(name,{})
    warning=override.get('warning',config.get('psi_warning',config['psi_alert']))
    alert=override.get('alert',config['psi_alert'])
    if not all(isinstance(v,(int,float)) and math.isfinite(v) and v>=0 for v in (warning,alert)) or warning>alert:
        raise ValueError(f'Invalid PSI warning/alert thresholds for {name}')
    return {'warning':float(warning),'alert':float(alert),
            'source':'calibrated_feature' if override else 'uncalibrated_default'}


def feature_group(name: str) -> str:
    if '_COUNT_' in name or '_VALID_' in name:return 'coverage'
    return 'calendar_age' if name=='DAYS_SINCE_FIRST_SEEN' else 'sensor'
