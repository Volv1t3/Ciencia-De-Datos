import logging
from threading import Lock
from api.models.snapshot import Snapshot

class Registry:
    def __init__(self, loader):
        self.loader = loader
        self.current: Snapshot | None = None
        self.reload_failed = False
        self._lock = Lock()

    def refresh(self) -> None:
        # A request retains its own snapshot while a new bundle loads.
        with self._lock:
            try:
                candidate = self.loader.load(self.current)
                self.current = candidate
                self.reload_failed = False
            except Exception:
                self.reload_failed = True
                logging.getLogger("pset4.api.registry").exception("Error recargando modelo; se conserva la versión anterior")
