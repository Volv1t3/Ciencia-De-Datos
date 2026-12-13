"""Publica la regla PSet 3 ajustada en el snapshot histórico, con un umbral sin labels."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np

from operational.filesystem import sync_directory
from retraining.datos import SnapshotCache, TRAINING_START
from retraining.evaluacion import cv_budget, training_module
from retraining.politica import load_policy
from retraining.reentrenar import REGISTRY_CONFIG, registry


RULE_NAME = 'regla_R_198'
RULE_FEATURE = 'R_198'


def budget_threshold(frame, scores, budget):
    pl = training_module('pipeline')
    threshold = pl.umbral_para_presupuesto(frame.SSD_KEY, frame.OBSERVATION_DATE, scores, budget)
    if not math.isfinite(threshold):
        return 1.0 if np.max(scores) < 1 else None
    # Los faltantes puntúan cero según la regla. Nunca se tratan como evidencia de alerta.
    return threshold if threshold > 0 else float(np.nextafter(0.0, 1.0))


def export_rule(cache, signature, csv_path, k, directory):
    import mlflow.sklearn
    from mlflow.models import ModelSignature
    from mlflow.types.schema import Schema

    datos = training_module('datos')
    pl = training_module('pipeline')
    fit = cache.read(TRAINING_START, datos.FIN_ENTRENAMIENTO)
    meta = fit[['SSD_KEY', 'TARGET_30D']]
    positions = pl.muestra_por_disco(meta, 0.15, 42)
    model = pl.ReglaUmbralSMART(atributo=RULE_FEATURE)
    r198 = fit.iloc[positions, [fit.columns.get_loc(RULE_FEATURE)]]
    if not np.isfinite(r198[RULE_FEATURE]).any():
        raise ValueError('El entrenamiento carece de observaciones finitas de R_198')
    model.fit(r198, None)
    del fit, r198
    calibration = cache.read(datos.INICIO_PRUEBA, datos.FIN_PRUEBA)
    scores = model.predict_proba(calibration[[RULE_FEATURE]])[:, 1]
    budget = cv_budget(csv_path, RULE_NAME, k)
    threshold = budget_threshold(calibration, scores, budget)
    if threshold is None:
        raise ValueError('El presupuesto histórico de R_198 no admite un umbral representable en [0, 1]')
    directory = Path(directory)
    directory.parent.mkdir(parents=True, exist_ok=True)
    if directory.exists():
        raise FileExistsError(f'Ya existe {directory}; archivar el bundle anterior antes de instalar otro')
    digest = cache.manifest['dataset_sha256']
    fingerprint = hashlib.sha256((digest + str(threshold) + str(k)).encode()).hexdigest()[:16]
    meta = {'name': RULE_NAME, 'version': f'regla-{fingerprint}',
            'threshold': threshold, 'signature': signature, 'dataset_sha256': digest,
            'k': k, 'budget_per_1000': budget,
            'training_window': [TRAINING_START.isoformat(), datos.FIN_ENTRENAMIENTO.isoformat()],
            'calibration_window': [datos.INICIO_PRUEBA.isoformat(), datos.FIN_PRUEBA.isoformat()]}
    with TemporaryDirectory(dir=directory.parent) as temp:
        bundle = Path(temp) / 'bundle'
        bundle.mkdir()
        mlflow.sklearn.save_model(model, str(bundle / 'model'), serialization_format='cloudpickle',
                                 signature=ModelSignature(inputs=Schema.from_json(json.dumps(signature))),
                                 code_paths=[str(Path(pl.__file__).parent)])
        with mlflow.start_run(run_name='export_regla_R_198') as run:
            mlflow.set_tags({'fase': 'baseline', 'tipo': 'exportacion_respaldo'})
            mlflow.log_params({'origen': RULE_NAME, 'datos_sha256': digest, 'k': k,
                               'entrenamiento': ' a '.join(meta['training_window'])})
            mlflow.log_metrics({'tau_operacion': threshold, 'presupuesto_alertas_por_1000': budget})
            meta['run_id'] = run.info.run_id
        (bundle / 'fallback.json').write_text(json.dumps(meta, indent=2) + '\n')
        os.rename(bundle, directory)
        sync_directory(directory.parent, 'kestra')
    return meta


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', default='/workspace/fallback/regla_R_198')
    args = parser.parse_args()
    cache = SnapshotCache.from_env()
    mlflow, client, _ = registry()
    name = os.getenv('MLFLOW_MODEL_NAME', training_module('pipeline').NOMBRE_MODELO_REGISTRO)
    version = client.get_model_version_by_alias(name, 'champion').version
    signature = mlflow.models.get_model_info(f'models:/{name}/{version}').signature.inputs.to_dict()
    mlflow.set_experiment(os.getenv('MLFLOW_EXPERIMENTO', training_module('pipeline').NOMBRE_EXPERIMENTO))
    meta = export_rule(cache, signature, REGISTRY_CONFIG / 'costo_por_pliegue.csv', load_policy().k, args.output)
    print(json.dumps({key: value for key, value in meta.items() if key != 'signature'}, indent=2))


if __name__ == '__main__':
    main()
