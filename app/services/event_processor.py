from threading import Thread
from typing import Callable, Optional
from flask import current_app

class EventProcessor:
    """
    Handles event processing operations with dependency injection and error flag
    """
    
    def __init__(
        self,
        dataset: str,
        ingestion_table: str,
        update_func: Callable[[str, str, str, int], None],
        log_table: Optional[str] = None,
        log_func: Optional[Callable[[str, str, str, str, str], None]] = None,
        ingestion_thread: Optional[Thread] = None
    ):
        """
        Initialize processor with configurable error handling
        
        Args:
            dataset: BigQuery dataset name
            ingestion_table: Ingestion table name
            update_func: Function for updating event status
            log_table: Optional log table name
            log_func: Optional function for logging
            ingestion_thread: Optional thread to wait for
        """
        self.dataset = dataset
        self.ingestion_table = ingestion_table
        self.log_table = log_table
        self.update_func = update_func
        self.log_func = log_func
        self.ingestion_thread = ingestion_thread
        self.record_processing_json = None

    def set_record_processing_json(self, record_json: dict) -> None:
        self.record_processing_json = record_json
        return None

    def finalize_event(self, event_uuid: str, stage: str, status: str = "", message: str = "", error: bool = False) -> None:
        """
        Finalizes an event with optional logging
        """
        try:
            # Wait for ingestion if needed
            if self.ingestion_thread:
                self.ingestion_thread.join()

            # Always execute update
            update_thread = Thread(
                target=self.update_func,
                args=(event_uuid, self.dataset, self.ingestion_table, stage)
            )
            update_thread.start()

            if not error: return None
            
            # Logging of errors
            log_thread = Thread(
                target=self.log_func,
                args=(event_uuid, status, message, self.record_processing_json, self.dataset, self.log_table)
            )
            log_thread.start()

            return None

        except Exception as e:
            current_app.logger.error(f"Error finalizing event {event_uuid}: {str(e)}")
            raise