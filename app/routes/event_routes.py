from flask import Blueprint
from controllers.event_controller import EventController

bp = Blueprint('event', __name__)

@bp.route('/event/ingest', methods=['POST'])
def event_ingestion():
    # Calling the controller that controls the ingestion
    return EventController.ingest()
