"""Lectura del snapshot de PSet 3 y preparación de la ventana de comparación."""
from datetime import date
import os
from pathlib import Path

from retraining.evaluacion import training_module
from simulacion.drift import DRIFT_FEATURE, age_offset

TRAINING_START = date(2018, 1, 3)
META = ['SSD_KEY', 'OBSERVATION_DATE', 'DAYS_TO_FAILURE', 'TARGET_30D']


class SnapshotCache:
    def __init__(self, root):
        root = Path(root)
        self.source = root / 'obt_mc1'
        self.cache = root / 'cache_R'
        try:
            self.manifest = training_module('datos').leer_manifiesto(self.source)
            for file in ('X.npy', 'cache.json', 'meta.parquet', 'ssd_keys.parquet'):
                if not (self.cache / file).is_file():
                    raise FileNotFoundError(file)
        except FileNotFoundError as error:
            raise ValueError(
                f'Falta obt_mc1 o cache_R en {root}. Construir con python -m retraining.reentrenar cache'
            ) from error

    def read(self, start, end):
        return training_module('datos').cargar_cache(
            self.cache, desde=start, hasta=end, sha_esperado=self.manifest['dataset_sha256'])

    @classmethod
    def from_env(cls):
        return cls(os.getenv('DATOS_DIR', '/workspace/training-data'))


def build_cache(root):
    datos = training_module('datos')
    root = Path(root)
    source, cache = root / 'obt_mc1', root / 'cache_R'
    if not source.exists():
        datos.extraer_obt(source)
    return datos.construir_cache(source, cache)


def labeled(frame, *, require_both=False):
    known = frame.TARGET_30D.notna()
    result = frame if known.all() else frame.loc[known]
    if not result.TARGET_30D.isin([0, 1]).all():
        raise ValueError('Etiquetas fuera de 0/1')
    if result.empty or (require_both and result.TARGET_30D.nunique() != 2):
        raise ValueError('Ventana sin suficientes filas etiquetadas')
    if result.duplicated(['SSD_KEY', 'OBSERVATION_DATE']).any():
        raise ValueError('La caché contiene SSD-día duplicado')
    return result


def holdout_inputs(frame, columns, scenario, batch_id):
    features = frame.loc[:, columns].copy(deep=False)
    offset = age_offset(scenario, batch_id)
    if offset:
        if features[DRIFT_FEATURE].isna().any():
            raise ValueError('Falta edad observada en el lote alterado')
        features[DRIFT_FEATURE] = features[DRIFT_FEATURE] + offset
    return features
