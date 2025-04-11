# App context
from flask import current_app

# Timezone control
from pytz import timezone

# Tools for better logging
from google.cloud import logging as cloud_logging
from logging import getLogger, ERROR

# secretmanager: Library to retrieve secret variables within GCP.
# storage: Library that allows access to GCP storage buckets.
from google.cloud import secretmanager, storage, bigquery, pubsub_v1

from os import getenv

# Mexico City timezone
CDMX_TZ = timezone('America/Mexico_City')
"""
Constant representing the Mexico City (CDMX) timezone using `pytz` timezone format.

Usage:
------
Used to standardize timestamps in processes related to logs and records.

Example:
--------
fecha_hora = datetime.now().astimezone(CDMX_TZ)
"""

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

PUB_CLIENT = pubsub_v1.PublisherClient()
"""
PUB_CLIENT is an instance of `google.cloud.pubsub_v1.PublisherClient` used to interact with Google Cloud Pub/Sub.

This client allows publishing messages to topics, managing topic configurations, and handling other
operations related to the Pub/Sub messaging service.

Usage Example:
```
topic_path = PUB_CLIENT.topic_path("your-project-id", "your-topic-name")
future = PUB_CLIENT.publish(topic_path, b"Message payload", attribute_key="attribute_value")
future.result()  # Wait for publish confirmation
```
"""

# Initialize Google Cloud Logging client
LOG_CLIENT = cloud_logging.Client()
"""
Google Cloud Logging client.

Description:
------------
This client is used to send logs from the application to the Google Cloud Logging explorer, 
allowing centralized monitoring and visualization of event and error logs.
"""
LOG_CLIENT.setup_logging()  # Redirects Python logs to Google Cloud Logging

# Configure the logger. This is used to create error logs within Google Cloud.
LOGGER = getLogger()
"""
Python logger configured to report errors.

Description:
------------
This variable uses Python’s `logging` module to create a logger that manages error logs.
The logger is set to record only messages with `ERROR` level or higher.
"""
LOGGER.setLevel(ERROR)

# Initialize the Storage client
STORAGE_CLIENT = storage.Client()
"""
Google Cloud Storage client.

Description:
------------
This client allows interaction with Google Cloud Storage, enabling operations such as 
reading, writing, and deleting files in storage buckets.
"""

# Initialize the Secrets client
SECRET_CLIENT = secretmanager.SecretManagerServiceClient()
"""
Google Cloud Secret Manager client.

Description:
------------
This client is used to access Google Cloud Secret Manager, allowing retrieval of secrets 
such as passwords, tokens, and other credentials that need to be securely stored.
"""

def get_secret(secret_name: str) -> str:
    """
    Retrieves the value of a secret stored in Google Cloud Secret Manager.

    Args:
        secret_name (str):Name of the secret in Google Cloud Secret Manager.

    Returns:
        str: Value of the requested secret.
    """

    project_id = getenv("GOOGLE_CLOUD_PROJECT")
    name = f"projects/{project_id}/secrets/{secret_name}/versions/latest"
    try:
        response = SECRET_CLIENT.access_secret_version(name=name)
    except Exception as e:
        print(f"Error retrieving the secret from GCP: {e}")
        raise Exception(e)
    return response.payload.data.decode('UTF-8')

def get_file_by_name(filename, bucket_name):
    """
    Downloads the content of a specific file from a Google Cloud Storage bucket.

    Args:
        filename (str): Name of the file in the Google Cloud Storage bucket.
        bucket_name (str): Name of the Google Cloud Storage bucket from which the file should be retrieved.

    Returns:
        bytes: Binary content of the downloaded file.

    Exceptions:
    """

    bucket = STORAGE_CLIENT.bucket(bucket_name)
    blob = bucket.blob(filename)

    if not blob:
        raise Exception(f"File not found in the bucket")

    return blob.download_as_bytes()

def upload_supplier_file(file, filename):
    """Uploads a file to Google Cloud Storage."""

    # Google Cloud bucket configuration
    CLOUD_STORAGE_BUCKET = current_app.config.get("BUCKET_SKYLOGIC")
    folder_ingestion = current_app.config.get("FOLDER_BUCKET")

    # Create Google Cloud Storage client
    storage_client = storage.Client()

    # Get the bucket where the file will be stored
    bucket = storage_client.bucket(CLOUD_STORAGE_BUCKET)

    path = f"{folder_ingestion}/{filename}"

    # Create a blob to store the file
    blob = bucket.blob(path)

    # Upload the file
    blob.upload_from_file(file)

    print(f'File uploaded to the bucket')

def flatten_json(obj, parent_key="", flat_data=None):
    """
    Flattens a nested JSON into a simple key-value structure.

    Args:
        obj (dict or any data type): 
            - The JSON object to be flattened.
            - Can contain nested dictionary structures.
        parent_key (str, optional): 
            - Prefix used to construct the flattened keys. 
            - Used to maintain hierarchy in the final structure.
            - Default is an empty string.
        flat_data (dict, optional): 
            - Dictionary where the flattened keys and values are stored.
            - If not provided, it is initialized as an empty dictionary.

    Process:
    1. If the object is a dictionary, iterate over its key-value pairs.
    2. Construct a new key using `parent_key` as a prefix.
    3. Recursively call `flatten_json` to process nested levels.
    4. If the value is not a dictionary, store it in `flat_data` with the generated key.

    Returns:
    --------
    dict: Dictionary containing the flattened JSON structure.

    Example Usage:
    --------------
    Input:
    ```
    data = {
        "user": {
            "name": "John",
            "age": 30,
            "contact": {
                "email": "john@example.com",
                "phone": "123456789"
            }
        }
    }
    
    flatten_json(data)
    ``` 
    Output:
    ```
    {
        "user": "John",
        "age": 30,
        "email": "john@example.com",
        "phone": "123456789"
    }
    ```
    """
    if flat_data is None:
        flat_data = {}

    if isinstance(obj, dict):
        for key, value in obj.items():
            new_key = f"{parent_key}{key}" if parent_key == "" else f"{key}"
            flatten_json(value, new_key, flat_data)
    else:
        flat_data[parent_key] = obj

    return flat_data
