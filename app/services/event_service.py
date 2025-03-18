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
    def validate_event_data(data):
        """
        Dummy function
        
        Validates the event data.
        
        Args:
            data (dict): The event data to be validated.
        
        Returns:
            bool: True if the data is valid, False otherwise.
        """
        # Aquí iría la lógica de validación
        if not data:
            return False
        return True
