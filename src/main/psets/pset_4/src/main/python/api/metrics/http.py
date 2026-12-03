from time import perf_counter
from fastapi import Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
REQUESTS = Counter("pset4_http_requests_total", "Solicitudes HTTP", ["method", "route", "status"])
LATENCY = Histogram("pset4_http_request_duration_seconds", "Latencia HTTP", ["method", "route"])


async def medir_solicitud(request: Request, call_next):
    inicio = perf_counter()
    status = 500
    try:
        response = await call_next(request)
        status = response.status_code
        return response
    finally:
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        if path != "/metrics":
            REQUESTS.labels(request.method, path, str(status)).inc()
            LATENCY.labels(request.method, path).observe(perf_counter() - inicio)



def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
