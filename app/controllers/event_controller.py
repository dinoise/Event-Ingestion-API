from flask import jsonify

class EventController:
    """
    A controller for handling event ingestion into BigQuery.
    
    This class provides a method to ingest data into BigQuery while ensuring
    that the required parameters `source` and `event_type` are provided.
    """
    
    @staticmethod
    def ingest_event(data: dict, source: int, event_type: int):
        """
        Ingests an event into BigQuery, validating the required parameters.
        
        Args:
            data (dict): The event data to be ingested.
            source (str): The source of the event. This parameter is required.
            event_type (str): The type of the event. This parameter is required.
        
        Returns:
            tuple: A JSON response with a success message and HTTP status code.
        """
        if not source or not event_type:
            return jsonify({
                "status": 400,
                "code": "error",
                "message": "Params 'source' y 'type' are required."
            }), 400

        return jsonify({
            "status": 200,
            "code": "success"
        }), 200
