import logging
import re
from time import perf_counter
from uuid import uuid4
from operational.logging import bind_context

async def correlate_request(request, call_next):
    incoming = request.headers.get("X-Request-ID", "")
    identity = incoming if re.fullmatch(r"[A-Za-z0-9_-]{1,100}", incoming) else str(uuid4())
    started = perf_counter()
    status = 500
    with bind_context(request_id=identity, trace_id=identity):
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Request-ID"] = identity
            return response
        finally:
            route = request.scope.get("route")
            logging.getLogger("pset4.api.http").info("request_completed", extra={
                "method": request.method, "route": getattr(route, "path", "unmatched"),
                "status": status, "latency_ms": (perf_counter() - started) * 1000})
