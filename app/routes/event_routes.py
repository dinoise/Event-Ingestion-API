from flask import Blueprint, jsonify, request
from controllers.event_controller import EventController

bp = Blueprint('event_ingestion', __name__)

@bp.route('/event/ingest', methods=['POST'])
def event_ingestion():
    # Getting the source and tipe information
    source = request.args.get('source')
    event_type = request.args.get('type')

    # Getting the body of the request
    data = request.get_json()

    # Calling the controller that controls the ingestion
    return EventController.ingest_event(data, source, event_type)
