# config.py
from os import getenv

class Config:
    """Configuraciones comunes"""
    FLASK_ENV = getenv("FLASK_ENV", "dev")
    PROJECT_ID = getenv("GOOGLE_CLOUD_PROJECT")

class DevelopmentConfig(Config):
    """Configuraciones para desarrollo"""
    # Bitacora
    DATASET = ""

class ProductionConfig(Config):
    """Configuraciones para producción"""
    # Bitacora
    DATASET = ""

# Diccionario para seleccionar la configuración según el entorno
config_by_name = {
    'dev': DevelopmentConfig,
    'prod': ProductionConfig
}
