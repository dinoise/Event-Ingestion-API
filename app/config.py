# config.py
from os import getenv
from dotenv import load_dotenv

load_dotenv()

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
    DATASET_DELIVERNOW = "BQ_DS_RAW_DELIVERNOW_DEV"

    # Dectect if we are in local (CLOUD_VAR is a variable defined in Cloud Run)
    IS_NOT_LOCAL = getenv("CLOUD_VAR") is not None
    
    # Configuration for MySQL
    DB_HOST = "MYSQL_IP_PRIVATE" if IS_NOT_LOCAL else "MYSQL_IP_PUBLIC"
    DB_PORT = "MYSQL_PORT"
    DB_USER = "MYSQL_USR_DELIVERNOW_DEV"
    DB_PASSWORD = "MYSQL_PASS_DELIVERNOW_DEV"
    DB_NAME = "MYSQL_DB_DELIVERNOW_DEV"

class ProductionConfig(Config):
    """Configuraciones para producción"""
    DATASET_DELIVERNOW = "BQ_DS_RAW_DELIVERNOW_DEV"

    # Configuration for MySQL
    DB_HOST = "MYSQL_IP_PRIVATE"
    DB_PASSWORD = "MYSQL_PASS_DELIVERNOW_DEV"
    DB_NAME = "MYSQL_DB_DELIVERNOW_DEV"

# Dictionary to select the environment
config_by_name = {
    'dev': DevelopmentConfig,
    'prod': ProductionConfig
}