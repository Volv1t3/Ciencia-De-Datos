# Estado operacional durable

transactions/pending/: documentos completos publicados por el API.
transactions/processed/YYYY-MM-DD/: documentos confirmados por Kestra, enriquecidos con hash y contexto de ingesta.

Los archivos de runtime están ignorados por git y excluidos del contexto Docker. Hacer backup y vigilar capacidad; no eliminar pending antes de confirmar la ingesta. No hay borrado automático de processed. Las credenciales no se guardan aquí.
