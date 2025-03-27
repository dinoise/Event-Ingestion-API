import re

from google.api_core.exceptions import GoogleAPIError

from flask import jsonify, request, current_app
from services.event_service import EventService
from utils.database_logger import DatabaseLogger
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

        event_data = EventService.get_event_by_id(event_type_id)
        if not event_data:
            return jsonify({
                "status": 404,
                "code": "error",
                "message": "Event not found."
            }), 404
        
        source_data = EventService.get_source_by_id(source_id)
        if not source_data:
            return jsonify({
                "status": 404,
                "code": "error",
                "message": "Source not found."
            }), 404
    
        # Create a register in ingestion_event 
        TBL_INGESTION_EVENT = get_secret( current_app.config.get("TBL_INGESTION_EVENT") )
        try:
            event_uuid = EventService.insert_ingestion_event(event_type_id, source_id, source_data, event_data, data, DATASET_DELIVERNOW, TBL_INGESTION_EVENT)
        except GoogleAPIError as bq_error:
            error_msg = f"Error of BigQuery in the insertion of the event: {bq_error}"
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
        except Exception as e:
            error_msg = f"Exception in the insertion of the event: {e}"
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
        
        if not event_uuid:
            return jsonify({
                "status": 500,
                "code": "error",
                "message": "Event cannot be inserted"
            }), 500
        
        mapping = EventService.get_mapping_by_event_type_id(event_type_id)
        if not mapping:
            error_msg = f"Exception getting the mapped columns: {e}"
            EventService.update_event(event_uuid, DATASET_DELIVERNOW, TBL_INGESTION_EVENT, processing_stage=6)
            DatabaseLogger.log_to_db(event_uuid, "NO_MAPPING", error_msg)
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
        
        target_labels_types = {}
        target_columns = []
        origin_columns = []
        target_table = None

        for row in mapping:
            if not target_table:
                target_table = row.get("mapping_target_table")
            mapping_origin_column = row.get("mapping_origin_column")
            mapping_target_column = row.get("mapping_target_column")
            if mapping_origin_column and mapping_target_column:
                origin_columns.append(mapping_origin_column)
                target_columns.append(mapping_target_column)
                target_labels_types[mapping_target_column] = row.get("mapping_data_type")
        
        if not target_columns or not origin_columns or not target_labels_types or not target_table:
            error_msg = "No mapping for this event"
            DatabaseLogger.log_to_db(event_uuid, "NO_MAPPING", error_msg)
            return jsonify({
                "status": 400,
                "code": "error",
                "message": error_msg
            }), 400

        try:
            EventService.validate_columns(data, origin_columns)
        except Exception as e:
            error_msg = f"Exception validating columns: {e}"
            EventService.update_event(event_uuid, DATASET_DELIVERNOW, TBL_INGESTION_EVENT, processing_stage=6)
            DatabaseLogger.log_to_db(event_uuid, "VALIDATE_COLUMNS", error_msg)
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
        
        try:
            data_with_new_names = EventService.rename_columns(data, origin_columns, target_columns)
        except Exception as e:
            error_msg = f"Exception renaming columns: {e}"
            EventService.update_event(event_uuid, DATASET_DELIVERNOW, TBL_INGESTION_EVENT, processing_stage=6)
            DatabaseLogger.log_to_db(event_uuid, "RENAMING_COLUMNS", error_msg)
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
        
        try:
            EventService.validate_data_types(data_with_new_names, target_labels_types)
        except Exception as e:
            error_msg = f"Exception validating data types: {e}"
            EventService.update_event(event_uuid, DATASET_DELIVERNOW, TBL_INGESTION_EVENT, processing_stage=6)
            DatabaseLogger.log_to_db(event_uuid, "VALIDATE_DATATYPES", error_msg)
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
        
        event_msg = EventService.create_event_msg(data_with_new_names, event_data.get("event_type_story_message"))
        print(f"Message: {event_msg}")

        # Ingest the data in the mapped table
        try:
            EventService.ingest_data(data_with_new_names, target_table, event_uuid, event_msg=event_msg)
        except GoogleAPIError as bq_error:
            error_msg = f"Error of BigQuery in the insertion of data: {bq_error}"
            DatabaseLogger.log_to_db(event_uuid, "INSERTION_DATA", error_msg)
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
        except Exception as e:
            error_msg = f"Exception in the insertion of data: {e}"
            DatabaseLogger.log_to_db(event_uuid, "INSERTION_DATA", error_msg)
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500

        EventService.update_event(event_uuid, DATASET_DELIVERNOW, TBL_INGESTION_EVENT, processing_stage=2)

        return jsonify({
            "status": 200,
            "code": "success"
        }), 200
