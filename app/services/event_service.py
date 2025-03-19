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
                    event_type_action 
                FROM `{dataset}.{tbl_events}` 
                WHERE event_type_id = @event_type_id
                    AND event_type_status = "active"
                LIMIT 1
            )
            SELECT 
                sd.source_description,
                ed.event_domain, 
                ed.event_stage, 
                ed.event_type_action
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
                "event_domain": row.event_domain,
                "event_stage": row.event_stage,
                "event_type_action": row.event_type_action
            }
        except StopIteration:
            return None

        return unified_data