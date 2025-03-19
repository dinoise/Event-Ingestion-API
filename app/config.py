# config.py
from os import getenv

class Config:
    """Configuraciones comunes"""
    FLASK_ENV = getenv("FLASK_ENV", "dev")
    PROJECT_ID = getenv("GOOGLE_CLOUD_PROJECT")

    TBL_STAGES = "BQ_TB_PROC_STAGES"
    TBL_SOURCES = "BQ_TB_SOURCES"
    TBL_EVENT_MAP = "BQ_TB_EVENT_MAP"
    TBL_EVENT_TYPE = "BQ_TB_EVENT_TYPE"
    TBL_INGESTION_EVENT = "BQ_TB_INGESTION_EVENT"
    TBL_INGESTION_PAYLOAD = "BQ_TB_INGESTION_PAYLOAD"
    TBL_PROC_LOG = "BQ_TB_PROC_LOG"

class DevelopmentConfig(Config):
    """Configuraciones para desarrollo"""
    # Bitacora
    DATASET_DELIVERNOW = "BQ_DS_RAW_DELIVERNOW_DEV"

class ProductionConfig(Config):
    """Configuraciones para producción"""
    # Bitacora
    DATASET = ""

# Diccionario para seleccionar la configuración según el entorno
config_by_name = {
    'dev': DevelopmentConfig,
    'prod': ProductionConfig
}
