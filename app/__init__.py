from flask import Flask
from config import config_by_name

def create_app(config_name):
    app = Flask(__name__)
    app.config.from_object(config_by_name[config_name])

    # Import event blueprint and register it in the app
    from routes.event_routes import bp as event_bp 
    app.register_blueprint(event_bp)

    return app
