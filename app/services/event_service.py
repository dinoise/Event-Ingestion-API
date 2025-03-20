import re

from flask import current_app
from google.cloud import bigquery
from uuid import uuid4
import pandas as pd
from pandas_gbq import to_gbq

# Inicializa el cliente de BigQuery
BQ_CLIENT = bigquery.Client()
"""
BQ_CLIENT is an instance of `google.cloud.bigquery.Client` used to interact with Google BigQuery.

This client allows executing queries, inserting data, managing datasets, and performing other 
operations within a Google Cloud BigQuery project.

Usage Example:
```
    query_job = BQ_CLIENT.query("SELECT * FROM dataset.table")
    results = query_job.result()  # Fetch query results
```
"""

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
        # Construir la estructura STRUCT
        structs = []
        for key, value in payload.items():
            # Construir el STRUCT para cada valor
            struct_value = f"STRUCT("
            struct_value += f"'{value}' AS string_value, " if isinstance(value, str) else "CAST(NULL AS STRING) AS string_value, "
            struct_value += f"{value} AS int_value, " if isinstance(value, int) else "CAST(NULL AS INT64) AS int_value, "
            struct_value += f"{value} AS float_value, " if isinstance(value, float) else "CAST(NULL AS FLOAT64) AS float_value, "
            struct_value += "CAST(NULL AS FLOAT64) AS double_value"
            struct_value += ")"

            # Construir el STRUCT completo (key + value)
            structs.append(
                f"STRUCT("
                f"'{key}' AS key, "
                f"[{struct_value}] AS value"
                f")"
            )

        # Unir todos los STRUCT en un ARRAY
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
                1,
                'api',
                TRUE,
                'pointer to metadata: schema.catalog.table(s)',
                CURRENT_TIMESTAMP(),
                CAST(NULL AS TIMESTAMP),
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
    def get_columns_mapping(event_type_id: str, data: dict, dataset: str, tbl_mapping: str) -> tuple:
        query = f"""
            SELECT
                event_mapping_uuid,
                mapping_sequence,
                mapping_data_type,
                mapping_nullable,
                mapping_target_table,
                mapping_target_column,
                mapping_target_label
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
        target_label = []
        target_table = None

        for row in result:
            if not target_table:
                target_table = row.mapping_target_table
            if row.mapping_target_column and row.mapping_target_label:
                target_label.append(row.mapping_target_label)
                target_columns.append(row.mapping_target_column)
                target_labels_types[row.mapping_target_label] = row.mapping_data_type

        return target_columns, target_label, target_labels_types, target_table

    @staticmethod
    def validate_columns(data: dict, target_columns: list) -> None:
        datos_claves = list(data.keys())
        columnas_faltantes = [col for col in target_columns if col not in datos_claves]
        if columnas_faltantes:
            raise Exception(f"Columns missing: {columnas_faltantes}")
        
    @staticmethod
    def rename_columns(data: dict, target_columns: list, target_label: list) -> dict:
        mapping = dict(zip(target_columns, target_label))
        
        data_con_nuevos_nombres = {
            mapping[key]: value for key, value in data.items() if key in mapping
        }
                
        return data_con_nuevos_nombres

    @staticmethod
    def validate_data_types(data: dict, target_labels_types: dict) -> None:
        for key, value in data.items():
            expected_type = target_labels_types.get(key)
            if expected_type:
                if expected_type == 'STRING':
                    if not isinstance(value, str):
                        raise TypeError(f"El valor de '{key}' no es de tipo STRING")
                elif expected_type == 'INT64':
                    if not isinstance(value, int):
                        raise TypeError(f"El valor de '{key}' no es de tipo INT64")
                elif expected_type == 'FLOAT64':
                    if not isinstance(value, float):
                        raise TypeError(f"El valor de '{key}' no es de tipo FLOAT64")
                elif expected_type == 'GEOGRAPHY':
                    if not re.match(r'^-?\d+(\.\d+)?,\s*-?\d+(\.\d+)?$', value):
                        raise TypeError(f"El valor de '{key}' no es de tipo GEOGRAPHY")
                else:
                    raise ValueError(f"Tipo de dato no soportado: {expected_type}")

    @staticmethod
    def ingest_data(data: dict, table: str, uuid_event: str) -> None:
        data['uuid_evento_origen'] = uuid_event
        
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

        print(f'Datos cargados en la tabla seleccionada {table}.')
        return None
