from google.cloud import bigquery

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
    def get_event_data(event_type_id: str, dataset: str, tbl: str) -> dict:
        """
        
        """
    
        query = f"""
        SELECT 
            event_domain, event_stage, event_type_action 
        FROM `{dataset}.{tbl}`
        WHERE event_type_id = @event_type_id
            AND event_type_status = "active"
        """

        # Parametros vinculados para evitar inyecciones SQL
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("event_type_id", "STRING", event_type_id),
            ]
        )

        # print(query)
        query_job = BQ_CLIENT.query(query, job_config=job_config)
        result = query_job.result()  # Esperar a que la consulta termine

        try:
            # Extraer los valores de la respuesta
            row = next(result)
            event_data = {
                "event_domain": row.event_domain,
                "event_stage": row.event_stage,
                "event_type_action": row.event_type_action
            }
        except StopIteration:
            return None
        return event_data
    
    @staticmethod
    def get_source_data(source_id: int, dataset: str, tbl: str) -> dict:
        """
        
        """
    
        query = f"""
        SELECT 
            source_description 
        FROM `{dataset}.{tbl}`
        WHERE source_id = @source_id
            AND source_status = "active"
        """

        # Parametros vinculados para evitar inyecciones SQL
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("source_id", "INT64", source_id),
            ]
        )

        # print(query)
        query_job = BQ_CLIENT.query(query, job_config=job_config)
        result = query_job.result()  # Esperar a que la consulta termine

        try:
            # Extraer los valores de la respuesta
            row = next(result)
        except StopIteration:
            return None
        return row.source_description
