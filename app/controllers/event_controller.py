from flask import jsonify, request, current_app
from services.event_service import EventService
from utils.utils import get_secret

class EventController:
    """
    A controller for handling event ingestion into BigQuery.
    
    This class provides a method to ingest data into BigQuery while ensuring
    that the required parameters `source` and `event_type` are provided.
    """
    
    @staticmethod
    def ingest() -> tuple:
        """
        Ingests an event into BigQuery, validating the required parameters.
        
        Returns:
            tuple: A JSON response with a success message and HTTP status code.
        """
        # Getting the source and tipe information
        source_id = request.args.get('source')
        event_type_id = request.args.get('type')

        # Getting the body of the request
        data = request.get_json()

        if not source_id or not event_type_id:
            return jsonify({
                "status": 400,
                "code": "error",
                "message": "Params 'source' y 'type' are required."
            }), 400
        
        if not data:
            return jsonify({
                "status": 400,
                "code": "error",
                "message": "No data to ingest."
            }), 400
        
        DATASET_DELIVERNOW = get_secret( current_app.config.get("DATASET_DELIVERNOW") )

        # Validate the existense of the source in Bigquery
        TBL_SOURCES = get_secret( current_app.config.get("TBL_SOURCES") )
        try:
            source_data = EventService.get_source_data(source_id, DATASET_DELIVERNOW, TBL_SOURCES)
        except Exception as e:
            print(f"Error {e}")

        if not source_data:
            return jsonify({
                "status": 404,
                "code": "error",
                "message": "Source not found."
            }), 404
        
        # Validate the existense of the type in Bigquery
        TBL_EVENT_TYPE = get_secret( current_app.config.get("TBL_EVENT_TYPE") )
        try:
            event_data = EventService.get_event_data(event_type_id, DATASET_DELIVERNOW, TBL_EVENT_TYPE)
        except Exception as e:
            print(f"Error {e}")

        if not event_data:
            return jsonify({
                "status": 404,
                "code": "error",
                "message": "Event not found."
            }), 404
        
        # Take the data of the source
        """
        1.- source_id
        """

        # Take the data of the event type
        """
            1.- event_domain
            2.- event_stage
            3.- event_type_action
        """

        # Create a register in ingestion_event & IN PARALLEL ingest payload & IN PARALLEL ingest file

        # Validate the columns and types for that event type

        # Ingest the data in the mapped table



        return jsonify({
            "status": 200,
            "code": "success"
        }), 200
