"""Only newly claimed IDs emit a warning. Lifecycle updates are retained separately."""
import logging
from operational.logging import bind_context,current_context


def notify_once(ledger,scope: dict, logical_at: str) -> list[dict]:
    emitted=[]
    for alert in ledger.states(scope):
        if alert['status']!='active':continue
        with bind_context(**scope,alert_id=alert['alert_id']):
            claimed=ledger.claim(alert['alert_id'],logical_at,current_context())
            if claimed is None:continue
            # Claim is durable before dispatch. A crash cannot cause a duplicate retry.
            # The canonical event retains the payload even if log delivery is interrupted.
            logging.getLogger('pset4.kestra.monitoring').warning('monitoring_alert',extra={'alert':claimed})
            emitted.append(claimed)
    return emitted
