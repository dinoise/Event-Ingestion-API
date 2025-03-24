import re
import pandas as pd

from flask import current_app
from google.cloud import bigquery

from uuid import uuid4
from pandas_gbq import to_gbq
from utils.utils import BQ_CLIENT

class EventService:
    """
    A service for handling the business logic of event ingestion into BigQuery.
    """
    
    @staticmethod
    def get_source_and_event_data(source_id: int, event_type_id: str, dataset: str, tbl_sources: str, tbl_events: str) -> dict:
        """

        """
        query = f"""
            WITH source_data AS (
                SELECT 
                    source_description 
                FROM `{dataset}.{tbl_sources}` 
                WHERE source_id = @source_id
                    AND source_status = "active"
                LIMIT 1
            ),
            event_data AS (
                SELECT 
                    event_domain, 
                    event_stage, 
                    event_type_action,
                    event_type_name
                FROM `{dataset}.{tbl_events}` 
                WHERE event_type_id = @event_type_id
                    AND event_type_status = "active"
                LIMIT 1
            )
            SELECT 
                sd.source_description,
                ed.event_domain, 
                ed.event_stage, 
                ed.event_type_action,
                ed.event_type_name
            FROM 
                source_data sd
                INNER JOIN event_data ed ON true;
        """

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("source_id", "INT64", source_id),
                bigquery.ScalarQueryParameter("event_type_id", "STRING", event_type_id),
            ]
        )

        query_job = BQ_CLIENT.query(query, job_config=job_config)
        result = query_job.result()

        try:
            row = next(result)
            unified_data = {
                "source_description": row.source_description,
                "event_type_action": row.event_type_action,
                "event_type_name": row.event_type_name
                # "event_domain": row.event_domain,
                # "event_stage": row.event_stage
            }
        except StopIteration:
            return None

        return unified_data
    
    @staticmethod
    def insert_ingestion_event(event_type_id:str, source_id: str,  source_event_data: dict, payload: dict, dataset: str, tbl_ingestion_event: str) -> str:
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

        query = f"""
            INSERT INTO `{dataset}.{tbl_ingestion_event}`  (
                event_type_id,
                event_uuid,
                source_id,
                event_logical_name,
                event_payload_file_name,
                event_payload_format,
                event_payload_total_records,
                ingestion_event_processing_stage_id,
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
                3,
                'api',
                TRUE,
                'pointer to metadata: schema.catalog.table(s)',
                CAST(NULL AS TIMESTAMP),
                CURRENT_TIMESTAMP(),
                {structs_value}
            );
        """

        event_uuid = str(uuid4())
        source_description =  source_event_data.get("source_description")
        event_type_action = source_event_data.get("event_type_action")
        event_type_name = source_event_data.get("event_type_name")
        event_logical_name = f"{source_description}.{event_type_name}.{event_type_action}"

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

        return event_uuid if query_job.num_dml_affected_rows > 0 else None

    @staticmethod
    def get_columns_mapping(event_type_id: str, dataset: str, tbl_mapping: str) -> tuple:
        query = f"""
            SELECT
                event_mapping_uuid,
                mapping_sequence,
                mapping_data_type,
                mapping_nullable,
                mapping_target_table,
                mapping_origin_column,
                mapping_target_column
            FROM
                `{dataset}.{tbl_mapping}`
            WHERE event_type_id = @event_type_id
                AND mapping_target_status = "active"
            ORDER BY mapping_sequence;
        """
        
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("event_type_id", "STRING", event_type_id)
            ]
        )

        query_job = BQ_CLIENT.query(query, job_config=job_config)
        result = query_job.result()

        target_labels_types = {}
        target_columns = []
        origin_columns = []
        target_table = None

        for row in result:
            if not target_table:
                target_table = row.mapping_target_table
            if row.mapping_origin_column and row.mapping_target_column:
                origin_columns.append(row.mapping_target_column)
                target_columns.append(row.mapping_origin_column)
                target_labels_types[row.mapping_target_column] = row.mapping_data_type

        return origin_columns, target_columns, target_labels_types, target_table

    @staticmethod
    def validate_columns(data: dict, target_columns: list) -> None:
        data_keys = list(data.keys())
        missing_columns = [col for col in target_columns if col not in data_keys]
        if missing_columns:
            raise Exception(f"Columns missing: {missing_columns}")
        
    @staticmethod
    def rename_columns(data: dict, origin_columns: list, target_columns: list) -> dict:
        mapping = dict(zip(target_columns, origin_columns))
        
        data_with_new_names = {
            mapping[key]: value for key, value in data.items() if key in mapping
        }

        return data_with_new_names

    @staticmethod
    def validate_data_types(data: dict, target_labels_types: dict) -> None:
        for key, value in data.items():
            expected_type = target_labels_types.get(key)
            if expected_type:
                if expected_type == 'STRING':
                    if not isinstance(value, str):
                        raise TypeError(f"The value of '{key}' it's not type STRING")
                elif expected_type == 'INT64':
                    if not isinstance(value, int):
                        raise TypeError(f"The value of '{key}' it's not type INT64")
                elif expected_type == 'FLOAT64' or expected_type == 'FLOAT':
                    if not isinstance(value, float):
                        raise TypeError(f"The value of '{key}' it's not type FLOAT64")
                elif expected_type == 'GEOGRAPHY':
                    if not re.match(r'^-?\d+(\.\d+)?,\s*-?\d+(\.\d+)?$', value):
                        raise TypeError(f"The value of '{key}' it's not type GEOGRAPHY")
                else:
                    raise ValueError(f"Datatype not supported: {expected_type}")
    
    @staticmethod
    def generate_event_msg(data: dict, event_type_id: str, dataset: str, tbl_events: str) -> str:
        query = f"""
            SELECT
                event_type_story_message
            FROM
                `{dataset}.{tbl_events}`
            WHERE event_type_id = @event_type_id
                AND event_type_status = "active"
            LIMIT 1;
        """
        
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("event_type_id", "STRING", event_type_id)
            ]
        )

        query_job = BQ_CLIENT.query(query, job_config=job_config)
        result = query_job.result()
        
        try:
            event_type_story_message = next(result).event_type_story_message
        except StopIteration:
            return None
        
        event_msg = event_type_story_message
        event_keys = re.findall(r'\$(\w+)', event_type_story_message)
        if not event_keys:
            return None
        
        for key in event_keys:
            if key in data:
                event_msg = event_msg.replace(f"${key}", data[key])

        return event_msg

    @staticmethod
    def ingest_data(data: dict, table: str, uuid_event: str, event_msg: str = None) -> None:
        data['uuid_evento_origen'] = uuid_event
        data['evento_origen_mensaje'] = event_msg if event_msg is not None else ""
        
        data = {key: [value] for key, value in data.items()}

        df = pd.DataFrame(data)
        df = df.where(pd.notnull(df), None)
        
        to_gbq(
            df,
            destination_table=table,
            project_id=current_app.config.get("PROJECT_ID"),
            if_exists='append',
            api_method="load_csv"
        )

        print(f'Data loaded in table {table}.')
        return None

    @staticmethod
    def update_event(uuid_event: str, dataset: str, tbl_ingestion_event: str, processing_stage: int = None) -> None:
        set_clauses = []

        if processing_stage is not None:
            set_clauses.append(f"ingestion_event_processing_stage_id = {processing_stage}")

        query = f"""
            UPDATE `{dataset}.{tbl_ingestion_event}` 
            SET {', '.join(set_clauses)}, event_timestamp_ingestion = CURRENT_TIMESTAMP
            WHERE event_uuid = @event_uuid
        """

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("event_uuid", "STRING", uuid_event)
            ]
        )

        query_job = BQ_CLIENT.query(query, job_config=job_config)
        query_job.result()

        return None