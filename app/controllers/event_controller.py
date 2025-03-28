from google.api_core.exceptions import GoogleAPIError

from threading import Thread

from uuid import uuid4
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
        event_uuid = str(uuid4())
        TBL_INGESTION_EVENT = get_secret( current_app.config.get("TBL_INGESTION_EVENT") )
        try:
            thread_ingestion_event = Thread(
                target=EventService.insert_ingestion_event,
                args=(event_type_id, source_id, event_uuid, source_data, event_data, 
                      data, DATASET_DELIVERNOW, TBL_INGESTION_EVENT)
            )
            thread_ingestion_event.start()
        except Exception as e:
            error_msg = f"Error starting the ingestion thread: {str(e)}"
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
                
        mapping = EventService.get_mapping_by_event_type_id(event_type_id)
        if not mapping:
            error_msg = "No mapping for this event"
            thread_ingestion_event.join()

            thread_update_event = Thread(
                    target=EventService.update_event,
                    args=(event_uuid, DATASET_DELIVERNOW, TBL_INGESTION_EVENT, 6)
                )
            thread_update_event.start()

            TBL_PROC_LOG = get_secret( current_app.config.get("TBL_PROC_LOG") )
            thread_log_to_db = Thread(
                    target=DatabaseLogger.log_to_db,
                    args=(event_uuid, "NO_MAPPING", error_msg, DATASET_DELIVERNOW, TBL_PROC_LOG)
                )
            thread_log_to_db.start()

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
        
        try:
            EventService.validate_columns(data, origin_columns)
        except Exception as e:
            error_msg = f"Exception validating columns: {e}"
            thread_ingestion_event.join()
            
            thread_update_event = Thread(
                    target=EventService.update_event,
                    args=(event_uuid, DATASET_DELIVERNOW, TBL_INGESTION_EVENT, 6)
                )
            thread_update_event.start()

            TBL_PROC_LOG = get_secret( current_app.config.get("TBL_PROC_LOG") )
            thread_log_to_db = Thread(
                    target=DatabaseLogger.log_to_db,
                    args=(event_uuid, "VALIDATE_COLUMNS", error_msg, DATASET_DELIVERNOW, TBL_PROC_LOG)
                )
            thread_log_to_db.start()

            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
        
        try:
            data_with_new_names = EventService.rename_columns(data, origin_columns, target_columns)
        except Exception as e:
            error_msg = f"Exception renaming columns: {e}"
            thread_ingestion_event.join()
            
            thread_update_event = Thread(
                    target=EventService.update_event,
                    args=(event_uuid, DATASET_DELIVERNOW, TBL_INGESTION_EVENT, 6)
                )
            thread_update_event.start()

            TBL_PROC_LOG = get_secret( current_app.config.get("TBL_PROC_LOG") )
            thread_log_to_db = Thread(
                    target=DatabaseLogger.log_to_db,
                    args=(event_uuid, "RENAMING_COLUMNS", error_msg, DATASET_DELIVERNOW, TBL_PROC_LOG)
                )
            thread_log_to_db.start()

            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
        
        try:
            EventService.validate_data_types(data_with_new_names, target_labels_types)
        except Exception as e:
            error_msg = f"Exception validating data types: {e}"
            thread_ingestion_event.join()
            
            thread_update_event = Thread(
                    target=EventService.update_event,
                    args=(event_uuid, DATASET_DELIVERNOW, TBL_INGESTION_EVENT, 6)
                )
            thread_update_event.start()

            TBL_PROC_LOG = get_secret( current_app.config.get("TBL_PROC_LOG") )
            thread_log_to_db = Thread(
                    target=DatabaseLogger.log_to_db,
                    args=(event_uuid, "VALIDATE_DATATYPES", error_msg, DATASET_DELIVERNOW, TBL_PROC_LOG)
                )
            thread_log_to_db.start()

            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500

        event_msg = EventService.create_event_msg(data_with_new_names, event_data.get("event_type_story_message"))
        print(f"Message: {event_msg}")
        
        try:
            thread_ingestion_data = Thread(
                target=EventService.ingest_data,
                args=(data_with_new_names, target_table, event_uuid, event_msg, current_app.config.get("PROJECT_ID"))
            )
            thread_ingestion_data.start()
        except Exception as e:
            error_msg = f"Error starting the ingestion of the data thread: {str(e)}"
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500

        thread_ingestion_event.join()
        thread_update_event = Thread(
                target=EventService.update_event,
                args=(event_uuid, DATASET_DELIVERNOW, TBL_INGESTION_EVENT, 2)
            )
        thread_update_event.start()

        return jsonify({
            "status": 200,
            "code": "success"
        }), 200
