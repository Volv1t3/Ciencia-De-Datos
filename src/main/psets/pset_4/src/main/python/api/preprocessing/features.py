"""Copied unchanged from PSet 3 FeaturesDerivadas; do not fit during serving."""
import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, TransformerMixin
from .configuration import ATRIBUTOS_CRITICOS_DEFECTO, FEATURE_DEGRADACION

class FeaturesDerivadas(BaseEstimator, TransformerMixin):
    """Agrega N_CRITICAL_DEGRADING_30D: cuántos atributos críticos empeoran en 30 días.

    Usa solo `{R|N}_{id}_MEAN_SHIFT_30D`, que compara la media de los últimos 30 días con la de
    los 30 anteriores: es información disponible el día de la predicción. Sin estado aprendido.
    """

    def __init__(self, atributos=ATRIBUTOS_CRITICOS_DEFECTO, representacion: str = "R",
                 salida: str = "pandas"):
        self.atributos = atributos
        self.representacion = representacion
        self.salida = salida  # "numpy": matriz float32 lista para XGBoost/árboles (una sola copia)

    def _columnas(self, X):
        return [c for a in self.atributos
                if (c := f"{self.representacion}_{a}_MEAN_SHIFT_30D") in X.columns]

    def fit(self, X, y=None):
        self.columnas_shift_ = self._columnas(X)
        self.feature_names_in_ = np.asarray(X.columns, dtype=object)
        return self

    def transform(self, X):
        shifts = X[self.columnas_shift_].to_numpy(dtype=np.float32, na_value=np.nan)
        degradacion = np.sum(shifts > 0, axis=1).astype(np.float32)  # NaN > 0 es False
        if self.salida == "numpy":
            salida = np.empty((len(X), X.shape[1] + 1), dtype=np.float32)
            salida[:, :-1] = X.to_numpy(dtype=np.float32, na_value=np.nan)
            salida[:, -1] = degradacion
            return salida
        # pandas: sin X.copy() (con 100M filas duplicaría ~170 GB); concat no copia las columnas
        sin_copia = {} if int(pd.__version__.split(".")[0]) >= 3 else {"copy": False}  # pandas 3: CoW
        return pd.concat([X, pd.Series(degradacion, index=X.index, name=FEATURE_DEGRADACION)],
                         axis=1, **sin_copia)

    def get_feature_names_out(self, input_features=None):
        return np.append(self.feature_names_in_, FEATURE_DEGRADACION)
