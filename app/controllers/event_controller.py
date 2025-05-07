# Flask libraries
from flask import jsonify, request, current_app

# Aux libraries
from threading import Thread
from uuid import uuid4

# Services
from services.event_processor import EventProcessor
from services.event_service import EventService

# Utils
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
        # Getting the source and type information
        source_id = request.args.get('source_id', default=None)
        event_type_id = request.args.get('event_type_id', default=None)
        mapping_id = request.args.get('mapping_id', default=None)
        if not source_id or not event_type_id or not mapping_id:
            return jsonify({
                "status": 400,
                "code": "error",
                "message": "Params 'source_id', 'event_type_id' and 'mapping_id' are required."
            }), 400
        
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
        
        # Getting the body of the request
        data = request.get_json()
        if not data:
            return jsonify({
                "status": 400,
                "code": "error",
                "message": "No data to ingest."
            }), 400
    
        DATASET_DELIVERNOW = get_secret( current_app.config.get("DATASET_DELIVERNOW") )
        TBL_INGESTION_EVENT = get_secret( current_app.config.get("TBL_INGESTION_EVENT") )
        
        event_uuid = str(uuid4())
        
        source_name =  source_data.get("source_name")
        event_type_action = event_data.get("event_type_action")
        event_type_name = event_data.get("event_type_name")
        event_logical_name = f"{source_name}.{event_type_name}.{event_type_action}"
        print("event_logical_name ", event_logical_name)
        
        # Create a register in ingestion_event 
        try:
            thread_ingestion_event = Thread(
                target=EventService.insert_ingestion_event,
                args=(event_type_id, 
                      source_id, 
                      event_uuid, 
                      event_logical_name, 
                      data, 
                      DATASET_DELIVERNOW, 
                      TBL_INGESTION_EVENT)
            )
            thread_ingestion_event.start()
        except Exception as e:
            error_msg = f"Error starting the ingestion thread: {str(e)}"
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500
        
        # Initiation of the Event Processor. This instance just process the finalization
        # of the event, updating the stage of the event and creating the log if necessary
        TBL_PROC_LOG = get_secret( current_app.config.get("TBL_PROC_LOG") )
        processor = EventProcessor(
            dataset=DATASET_DELIVERNOW,
            ingestion_table=TBL_INGESTION_EVENT,
            log_table=TBL_PROC_LOG,
            update_func=EventService.update_event,
            log_func=DatabaseLogger.log_to_db,
            ingestion_thread=thread_ingestion_event
        )

        mapping = EventService.get_mapping_by_id(mapping_id)
        if not mapping:
            error_msg = "The mapping does not exists"
            result = "NO_MAPPING"

            processor.finalize_event(
                event_uuid=event_uuid,
                stage="ERROR",
                status=result,
                message=error_msg,
                error=True
            )

            return jsonify({
                "status": 404,
                "code": "error",
                "errors": [],
                "message": error_msg
            }), 404
        
        mapping_id = mapping.get('event_mapping_id', None)
        mapping_cols = EventService.get_mapping_columns_by_id(mapping_id)
        if not mapping_cols:
            error_msg = "No columns for this mapping"
            result = "NO_COLUMNS"

            processor.finalize_event(
                event_uuid=event_uuid,
                stage="ERROR",
                status=result,
                message=error_msg,
                error=True
            )

            return jsonify({
                "status": 404,
                "code": "error",
                "errors": [],
                "message": error_msg
            }), 404
        
        target_table = mapping.get('event_mapping_target_table')
        target_dataset = mapping.get('event_mapping_target_dataset')
        mapped_pairs = []
        origin_columns_types = {}
        nullable_values = {}
        regex_validations = {}

        for row in mapping_cols:
            origin_col, target_col = row.get("mapping_origin_column"), row.get("mapping_target_column")
            if origin_col and target_col:
                mapped_pairs.append( (origin_col, target_col) )
                origin_columns_types[origin_col] = row.get("mapping_data_type")
                nullable_values[origin_col] = row.get("mapping_nullable")
                regex_validations[origin_col] = row.get("mapping_validation_regex")
        
        try:
            EventService.validate_columns(data, mapped_pairs, nullable_values, regex_validations)
        except ValueError as e:
            error_msg = "Error validating columns"
            result = "VALIDATE_COLUMNS"
            error_list = e.args[0]  

            processor.set_record_processing_json(error_list)
            processor.finalize_event(
                event_uuid=event_uuid,
                stage="ERROR",
                status=result,
                message=error_msg,
                error=True
            )

            return jsonify({
                "status": 500,
                "code": "error",
                "errors": error_list,
                "message": error_msg
            }), 500
        except Exception as e:            
            error_msg = f"Exception validating columns: {e}"
            
            processor.finalize_event(
                event_uuid=event_uuid,
                stage="ERROR",
                status="VALIDATE_COLUMNS",
                message=error_msg,
                error=True
            )

            return jsonify({
                "status": 500,
                "code": "error",
                "errors": [],
                "message": error_msg
            }), 500

        try:
            EventService.validate_data_types(data, origin_columns_types)
        except ValueError as e:
            error_msg = "Error validating datatypes"
            result = "VALIDATE_DATATYPES"
            error_list = e.args[0]  

            processor.set_record_processing_json(error_list)
            processor.finalize_event(
                event_uuid=event_uuid,
                stage="ERROR",
                status=result,
                message=error_msg,
                error=True
            )

            return jsonify({
                "status": 500,
                "code": "error",
                "errors": error_list,
                "message": error_msg
            }), 500
        except Exception as e:
            error_msg = f"Exception validating datatypes: {e}"
            result = "VALIDATE_DATATYPES"
            
            processor.finalize_event(
                event_uuid=event_uuid,
                stage="ERROR",
                status=result,
                message=error_msg,
                error=True
            )

            return jsonify({
                "status": 500,
                "code": "error",
                "errors": [],
                "message": error_msg
            }), 500

        try:
            data_with_new_names = EventService.assign_columns(data, mapped_pairs)
        except Exception as e:
            error_msg = f"Exception renaming columns: {e}"
            result = "RENAMING_COLUMNS"
            
            processor.finalize_event(
                event_uuid=event_uuid,
                stage="ERROR",
                status=result,
                message=error_msg,
                error=True
            )

            return jsonify({
                "status": 500,
                "code": "error",
                "errors": [],
                "message": error_msg
            }), 500

        data_in_messages = {
            **data_with_new_names,
            "uuid_evento_origen": event_uuid,
            "event_logical_name": event_logical_name,
            "timestamp_creacion": ""
        }
        event_msg = EventService.create_event_msg(data_in_messages, event_data.get("event_type_story_message"))
        print(f"Message: {event_msg}")

        pubsub_topic = event_data.get("event_type_pubsub_topic_name", None)            
        try:
            thread_ingestion_data = Thread(
                target=EventService.ingest_data,
                args=(data_with_new_names, 
                      target_table, 
                      target_dataset, 
                      event_uuid, 
                      event_msg, 
                      current_app.config.get("PROJECT_ID"), 
                      event_logical_name, 
                      pubsub_topic)
            )
            thread_ingestion_data.start()
        except Exception as e:
            error_msg = f"Error starting the ingestion of the data thread: {str(e)}"
            return jsonify({
                "status": 500,
                "code": "error",
                "message": error_msg
            }), 500

        processor.finalize_event(
            event_uuid=event_uuid,
            stage="COMPLETED"
        )

        return jsonify({
            "status": 200,
            "code": "success"
        }), 200
