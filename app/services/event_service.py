# Aux libraries
import re
import pandas as pd
from pandas_gbq import to_gbq
from datetime import datetime, timezone
from typing import Any
from json import dumps

# GCP Libraries
from google.cloud import bigquery

# Utils
from utils.utils import BQ_CLIENT, PUB_CLIENT, pubsub_v1

# Models
from models.event_type import EventType
from models.source import Source
from models.event_mapping import EventMapping
from models.event_mapping_columns import EventMappingColumns

class EventService:
    """
    A service for handling the business logic of event ingestion into BigQuery.
    """
        
    @staticmethod
    def get_event_by_id(event_type_id: int) -> dict:
        event = EventType.query.filter_by(
            event_type_id=event_type_id,
            event_type_status="ACTIVE"
        ).first()
        
        if not event:
            return None

        return {
            'event_domain': event.event_domain,
            'event_stage': event.event_stage,
            'event_type_name': event.event_type_name,
            'event_type_description': event.event_type_description,
            'event_type_action': event.event_type_action,
            'event_type_pubsub_topic_name': event.event_type_pubsub_topic_name,
            'event_type_story_message': event.event_type_story_message
        }

    @staticmethod
    def get_source_by_id(source_id: int) -> dict:
        source = Source.query.filter_by(
            source_id=source_id,
            source_status="ACTIVE"
        ).first()
        
        if not source:
            return None

        return {
            'source_name': source.source_name,
            'source_description': source.source_description
        }
    
    @staticmethod
    def insert_ingestion_event(
        event_type_id: str, 
        source_id: str, 
        event_uuid: str, 
        event_logical_name: str,
        payload: dict, 
        dataset: str, 
        tbl_ingestion_event: str
    ) -> None:
        print("Ingestion of event")
        structs = []
        for key, value in payload.items():
            struct_value = f"STRUCT("
            struct_value += f"'{value}' AS string_value, " if isinstance(value, str) else "CAST(NULL AS STRING) AS string_value, "
            struct_value += f"{value} AS int_value, " if isinstance(value, int) else "CAST(NULL AS INT64) AS int_value, "
            struct_value += f"{value} AS float_value, " if isinstance(value, float) else "CAST(NULL AS FLOAT64) AS float_value, "
            struct_value += "CAST(NULL AS FLOAT64) AS double_value"
            struct_value += ")"

            structs.append(
                f"STRUCT("
                f"'{key}' AS key, "
                f"[{struct_value}] AS value"
                f")"
            )

        structs_value = f"[{', '.join(structs)}]"
        
        print("Structs created")

        query = f"""
            INSERT INTO `{dataset}.{tbl_ingestion_event}`  (
                event_type_id,
                event_uuid,
                source_id,
                event_logical_name,
                event_payload_file_name,
                event_payload_format,
                event_payload_total_records,
                ingestion_event_processing_stage,
                ingestion_event_source,
                ingestion_event_is_standard,
                custom_field_structure,
                event_timestamp_ingestion,
                event_timestamp_processing,
                event_payload_data
            ) VALUES (
                @event_type_id,
                @event_uuid,
                @source_id,
                @event_logical_name,
                CAST(NULL AS STRING),
                'json',
                1,
                'PROCESSING',
                'api',
                TRUE,
                'pointer to metadata: schema.catalog.table(s)',
                CAST(NULL AS TIMESTAMP),
                CURRENT_TIMESTAMP(),
                {structs_value}
            );
        """

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("event_type_id", "STRING", event_type_id),
                bigquery.ScalarQueryParameter("event_uuid", "STRING", event_uuid),
                bigquery.ScalarQueryParameter("source_id", "STRING", source_id),
                bigquery.ScalarQueryParameter("event_logical_name", "STRING", event_logical_name)
            ]
        )

        query_job = BQ_CLIENT.query(query, job_config=job_config)
        query_job.result()

        print("Query excecuted")
        
        return None

    @staticmethod
    def get_mapping_by_type_source_id(event_type_id: int, source_id: int) -> dict:
        if not event_type_id or not source_id:
            return {}
        
        mapping = EventMapping.query.filter_by(
            event_type_id=event_type_id,
            source_id=source_id,
            event_mapping_status="ACTIVE"
        ).first()
        
        if not mapping:
            return {}
        
        return {
            'event_mapping_id': mapping.event_mapping_id,
            'event_mapping_target_dataset': mapping.event_mapping_target_dataset,
            'event_mapping_target_table': mapping.event_mapping_target_table
        }
    
    @staticmethod
    def get_mapping_by_id(mapping_id: int) -> dict:
        if not mapping_id:
            return {}
        
        mapping = EventMapping.query.filter_by(
            event_mapping_id=mapping_id,
            event_mapping_status="ACTIVE"
        ).first()
        
        if not mapping:
            return {}
        
        return {
            'event_mapping_id': mapping.event_mapping_id,
            'event_mapping_target_dataset': mapping.event_mapping_target_dataset,
            'event_mapping_target_table': mapping.event_mapping_target_table
        }
    
    @staticmethod
    def get_mapping_columns_by_id(event_mapping_id: int) -> list:
        if not event_mapping_id:
            return []
        
        columns = EventMappingColumns.query.filter_by(
            event_mapping_id=event_mapping_id,
            mapping_target_status="ACTIVE"
        ).order_by(
            EventMappingColumns.mapping_sequence.asc()
        ).all()
        
        if not columns:
            return []
        
        return [{
            'mapping_origin_column': c.mapping_origin_column,
            'mapping_target_column': c.mapping_target_column,
            'mapping_data_type': c.mapping_data_type,
            'mapping_nullable': c.mapping_nullable,
            'mapping_validation_regex': c.mapping_validation_regex
        } for c in columns]
    
    @staticmethod
    def validate_columns(
        data: dict[str, Any], 
        mapped_pairs: list[tuple[str, str]], 
        nullable_values: dict[str, bool], 
        regex_validations: dict[str, str]
    ) -> None:
        errors = []
        
        for origin_col, _ in mapped_pairs:
            # Verify if the columns is not present
            if origin_col not in data:
                if not nullable_values.get(origin_col, False):
                    errors.append({
                        "type": "MissingError",
                        "column": origin_col
                    })
                continue
            
            # Verify if the value is null
            if not data[origin_col] and data[origin_col] != 0 and data[origin_col] is not False:
                errors.append({
                    "type": "EmptyError",
                    "column": origin_col
                })

            # Veriying if there is a regex for this column to validate
            if not regex_validations.get(origin_col): continue                

            # When there is a regex, validate it
            try:
                if not re.fullmatch(regex_validations[origin_col], str(data[origin_col])):
                    errors.append({
                        "type": "FormatError",
                        "column": origin_col
                    })
            except re.error:
                errors.append({
                    "type": "InvalidRegexError",
                    "column": origin_col
                })
        
        if errors:
            raise ValueError(errors)
        
    @staticmethod
    def assign_columns(
        data: dict[str, Any], 
        mapped_pairs: list[tuple[str, str]]
    ) -> dict[str, Any]:

        data_with_new_names = {
            target_col: data[origin_col] for origin_col, target_col in mapped_pairs if origin_col in data
        }

        return data_with_new_names

    @staticmethod
    def validate_data_types(data: dict, origin_columns_types: dict) -> None:
        errors = []
        
        type_validators = {
            'STRING': lambda v, k: isinstance(v, str),
            'INT64': lambda v, k: isinstance(v, int),
            'FLOAT64': lambda v, k: isinstance(v, float),
            'FLOAT': lambda v, k: isinstance(v, float),
            'GEOGRAPHY': lambda v, k: bool(re.match(r'^-?\d+(\.\d+)?,\s*-?\d+(\.\d+)?$', v)) if isinstance(v, str) else False
        }

        for key, value in data.items():
            expected_type = origin_columns_types.get(key)
            
            if not expected_type:
                continue
                
            if expected_type not in type_validators:
                errors.append({
                    "type": "UnsupportedTypeError",
                    "column": key
                })
                continue
                
            if not type_validators[expected_type](value, key):
                errors.append({
                    "type": "TypeMismatchError",
                    "column": key
                })
    
        if errors:
            raise ValueError(errors)

    @staticmethod
    def create_event_msg(data: dict, event_msg_template: str) -> str:
        if not data or not event_msg_template:
            return None
        
        event_keys = re.findall(r'\$(\w+)', event_msg_template)
        if not event_keys:
            return None

        event_msg = event_msg_template
        for key in event_keys:
            if key in data:
                if key == "timestamp_creacion":
                    event_msg = event_msg.replace(f"$timestamp_creacion", str( datetime.now(timezone.utc) ))
                    continue
                event_msg = event_msg.replace(f"${key}", str(data[key]))

        return event_msg
        
    @staticmethod
    def ingest_data(
        data: dict, 
        dataset: str,
        table: str, 
        uuid_event: str, 
        event_msg: str, 
        project_id: str, 
        event_logical_name: str,
        pubsub_topic: str
    ) -> None:
        data['uuid_evento_origen'] = uuid_event
        data['evento_origen_mensaje'] = event_msg if event_msg is not None else ""
        
        data_foramatted = {key: [value] for key, value in data.items()}

        df = pd.DataFrame(data_foramatted)
        df = df.where(pd.notnull(df), None)
        
        full_table = f"{dataset}.{table}"
        to_gbq(
            df,
            destination_table=full_table,
            project_id=project_id,
            if_exists='append',
            api_method="load_csv"
        )

        print(f'Data loaded in table {full_table}.')

        # Calling the pub/sub topic
        print(F"pubsub_topic: {pubsub_topic}")
        try:
            topic_path = PUB_CLIENT.topic_path(project_id, pubsub_topic)
            
            message_json = dumps({
                "event_uuid": uuid_event,
                "event_data": data,
                "event_msg": event_msg,
                "event_logical_name": event_logical_name,
                "target_dataset": dataset,
                "target_table": table
            })

            print(message_json)
            message_bytes = message_json.encode('utf-8')
            
            future = PUB_CLIENT.publish(topic_path, data=message_bytes)
            message_id = future.result()
            
            print(f"Message published to {pubsub_topic} with ID: {message_id}")
        except Exception as e:
            print(f"Error publishing to Pub/Sub: {str(e)}")

        return None

    @staticmethod
    def update_event(uuid_event: str, dataset: str, tbl_ingestion_event: str, processing_stage: str) -> None:
        set_clauses = []

        if processing_stage is not None:
            set_clauses.append(f"ingestion_event_processing_stage = '{processing_stage}'")

        if not set_clauses: return None
        
        set_clauses.append("event_timestamp_ingestion = @event_timestamp")
        
        query = f"""
            UPDATE `{dataset}.{tbl_ingestion_event}` 
            SET {', '.join(set_clauses)}
            WHERE event_uuid = @event_uuid
        """

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("event_uuid", "STRING", uuid_event),
                bigquery.ScalarQueryParameter("event_timestamp", "TIMESTAMP", None if processing_stage == "ERROR" else datetime.now(timezone.utc))
            ]
        )

        query_job = BQ_CLIENT.query(query, job_config=job_config)
        query_job.result()

        return None