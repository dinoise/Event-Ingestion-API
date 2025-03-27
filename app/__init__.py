from flask import Flask
from config import config_by_name
from flask_sqlalchemy import SQLAlchemy
from utils.utils import get_secret
from urllib.parse import quote_plus

db = SQLAlchemy()

def create_app(config_name):
    app = Flask(__name__)
    app.config.from_object(config_by_name[config_name])

    DB_HOST = get_secret( app.config.get("DB_HOST") )
    DB_PORT = get_secret( app.config.get("DB_PORT") )
    DB_USER = get_secret( app.config.get("DB_USER") )
    DB_PASSWORD = get_secret( app.config.get("DB_PASSWORD") )
    DB_NAME = get_secret( app.config.get("DB_NAME") )

    encoded_password = quote_plus(DB_PASSWORD)

    # Configura la URI
    app.config['SQLALCHEMY_DATABASE_URI'] = f'mysql+pymysql://{DB_USER}:{encoded_password}@{DB_HOST}:{DB_PORT}/{DB_NAME}'
    app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False

    print( app.config.get("SQLALCHEMY_DATABASE_URI") )

    # Import event blueprint and register it in the app
    from routes.event_routes import bp as event_bp 
    app.register_blueprint(event_bp)

    # Link SQLAlchemy with the Flask app 
    db.init_app(app)

    return app
