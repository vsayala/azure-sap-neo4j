#!/usr/bin/env python3
"""
MongoDB to Delta Pipeline for Azure Databricks.
This script orchestrates the complete pipeline: MongoDB connection, change detection, 
and Delta table creation/overwriting.
"""

from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta

# Databricks imports
try:
    from pyspark.sql import SparkSession, DataFrame
    SPARK_AVAILABLE = True
except ImportError:
    SPARK_AVAILABLE = False
    print("Warning: PySpark not available. This script is designed for Databricks environment.")

# Import our custom modules
try:
    from mongodb_to_spark import MongoDBToSparkConverter
    from delta_table_manager import DeltaTableManager
    from change_detector_databricks import ChangeDetectorDatabricks
    from delta_history_manager import DeltaHistoryManager
    MODULES_AVAILABLE = True
except ImportError:
    MODULES_AVAILABLE = False
    print("Warning: Custom modules not available. Ensure all scripts are in the same directory.")


class MongoDBToDeltaPipeline:
    """Complete pipeline for MongoDB to Delta table synchronization."""
    
    def __init__(self, mongo_url: str, database_name: str, collection_name: str = "tables",
                 target_table: str = "your_catalog.your_schema.tables_sync"):
        self.mongo_url = mongo_url
        self.database_name = database_name
        self.collection_name = collection_name
        self.target_table = target_table
        
        # Initialize components
        self.mongo_converter = None
        self.delta_manager = None
        self.change_detector = None
        self.history_manager = None
        self.spark = None
        
        if not SPARK_AVAILABLE:
            raise RuntimeError("PySpark is required but not available")
        if not MODULES_AVAILABLE:
            raise RuntimeError("Custom modules are required but not available")
    
    def initialize_spark(self, spark: SparkSession):
        """Initialize Spark session and components."""
        try:
            self.spark = spark
            print("Initializing Spark components...")
            
            # Initialize MongoDB converter
            self.mongo_converter = MongoDBToSparkConverter(
                self.mongo_url, 
                self.database_name, 
                self.collection_name
            )
            
            # Initialize Delta table manager
            self.delta_manager = DeltaTableManager(self.spark)
            
            # Initialize change detector
            self.change_detector = ChangeDetectorDatabricks(
                self.mongo_url, 
                self.database_name, 
                self.collection_name
            )
            
            # Initialize history manager
            self.history_manager = DeltaHistoryManager(self.spark)
            
            print("All components initialized successfully")
            
        except Exception as e:
            print(f"Error initializing Spark components: {e}")
            raise
    
    def connect_mongodb(self) -> bool:
        """Connect to MongoDB."""
        try:
            if not self.mongo_converter:
                raise RuntimeError("Components not initialized. Call initialize_spark() first.")
            
            return self.mongo_converter.connect_mongodb()
            
        except Exception as e:
            print(f"Error connecting to MongoDB: {e}")
            return False
    
    def disconnect_mongodb(self):
        """Disconnect from MongoDB."""
        try:
            if self.mongo_converter:
                self.mongo_converter.disconnect_mongodb()
            if self.change_detector:
                self.change_detector.disconnect_mongodb()
        except Exception as e:
            print(f"Error disconnecting from MongoDB: {e}")
    
    def sync_all_tables(self, partition_by: List[str] = None, 
                        table_properties: Dict[str, str] = None) -> Dict[str, Any]:
        """Sync all tables from MongoDB to Delta tables."""
        try:
            if not self.mongo_converter or not self.delta_manager:
                raise RuntimeError("Components not initialized. Call initialize_spark() first.")
            
            print("Starting full table synchronization...")
            
            # Get all documents from MongoDB
            all_documents = self.mongo_converter.query_documents()
            
            if not all_documents:
                print("No documents found in MongoDB")
                return {"success": False, "error": "No documents found"}
            
            # Convert to Spark DataFrame
            df = self.mongo_converter.convert_to_spark_dataframe(all_documents, self.spark)
            
            if not df:
                print("Failed to convert documents to DataFrame")
                return {"success": False, "error": "DataFrame conversion failed"}
            
            # Create or overwrite the main table
            success = self.delta_manager.create_or_overwrite_table(
                df, self.target_table, partition_by, table_properties
            )
            
            if success:
                # Create history table if it doesn't exist
                history_success = self.history_manager.create_history_table(self.target_table)
                if not history_success:
                    print(f"Could not create history table for {self.target_table}")
                
                # Append current data to history table
                if history_success:
                    history_append_success = self.history_manager.append_to_history(
                        self.target_table, 
                        df, 
                        change_type="FULL_SYNC",
                        change_reason="Initial full synchronization",
                        changed_by="pipeline",
                        change_summary=f"Full sync of {df.count()} records from MongoDB"
                    )
                    if history_append_success:
                        print(f"Successfully appended to history table for {self.target_table}")
                    else:
                        print(f"Could not append to history table for {self.target_table}")
                
                # Get table info
                table_info = self.delta_manager.get_table_info(self.target_table)
                row_count = df.count()
                
                result = {
                    "success": True,
                    "table_name": self.target_table,
                    "rows_synced": row_count,
                    "columns": len(table_info.get('columns', [])),
                    "history_table_created": history_success,
                    "history_appended": history_append_success if history_success else False,
                    "sync_timestamp": datetime.now(datetime.UTC).isoformat()
                }
                
                print(f"Full sync completed successfully: {row_count} rows")
                return result
            else:
                return {"success": False, "error": "Table creation/overwrite failed"}
                
        except Exception as e:
            print(f"Error in full table sync: {e}")
            return {"success": False, "error": str(e)}
    
    def sync_changed_tables(self, since_timestamp: Optional[datetime] = None,
                           partition_by: List[str] = None,
                           table_properties: Dict[str, str] = None) -> Dict[str, Any]:
        """Sync only changed tables from MongoDB to Delta tables."""
        try:
            if not self.change_detector or not self.delta_manager:
                raise RuntimeError("Components not initialized. Call initialize_spark() first.")
            
            print("Starting incremental table synchronization...")
            
            # Detect changes
            changes = self.change_detector.detect_changes(since_timestamp)
            
            if not changes:
                print("No changes detected")
                return {"success": True, "changes_synced": 0, "message": "No changes detected"}
            
            # Process each change
            synced_tables = []
            failed_tables = []
            
            for change in changes:
                try:
                    # Get the full document
                    doc = change.get('full_document')
                    if not doc:
                        continue
                    
                    # Convert single document to DataFrame
                    df = self.mongo_converter.convert_to_spark_dataframe([doc], self.spark)
                    
                    if not df:
                        failed_tables.append({
                            'table_name': change.get('table_name'),
                            'error': 'DataFrame conversion failed'
                        })
                        continue
                    
                    # Create table name for this specific change
                    table_name = f"{self.target_table}_{change.get('table_name', 'unknown')}"
                    
                    # Create or overwrite table
                    success = self.delta_manager.create_or_overwrite_table(
                        df, table_name, partition_by, table_properties
                    )
                    
                    if success:
                        # Create history table if it doesn't exist
                        history_success = self.history_manager.create_history_table(table_name)
                        
                        # Append change to history table
                        if history_success:
                            # Get change summary from the change detection
                            field_changes = change.get('field_changes', {})
                            change_summary = f"Updated fields: {', '.join(field_changes.keys())}"
                            
                            history_append_success = self.history_manager.append_to_history(
                                table_name, 
                                df, 
                                change_type="UPDATE",
                                change_reason="Field change detected",
                                changed_by=change.get('full_document', {}).get('last_altered_by', 'unknown'),
                                change_summary=change_summary
                            )
                            
                            if history_append_success:
                                print(f"Successfully appended to history table for {table_name}")
                            else:
                                print(f"Could not append to history table for {table_name}")
                        else:
                            print(f"Could not create history table for {table_name}")
                        
                        # Log the change
                        self.change_detector.log_change(change)
                        
                        # Mark as processed
                        change_id = change.get('change_id', str(datetime.now(datetime.UTC)))
                        self.change_detector.mark_change_processed(change_id, success=True)
                        
                        synced_tables.append({
                            'table_name': change.get('table_name'),
                            'rows_synced': df.count(),
                            'history_table_created': history_success,
                            'history_appended': history_append_success if history_success else False,
                            'sync_timestamp': datetime.now(datetime.UTC).isoformat()
                        })
                        
                        print(f"Successfully synced table: {change.get('table_name')}")
                    else:
                        failed_tables.append({
                            'table_name': change.get('table_name'),
                            'error': 'Table creation/overwrite failed'
                        })
                        
                except Exception as e:
                    table_name = change.get('table_name', 'unknown')
                    print(f"Error syncing table {table_name}: {e}")
                    failed_tables.append({
                        'table_name': table_name,
                        'error': str(e)
                    })
            
            # Create summary result
            result = {
                "success": len(failed_tables) == 0,
                "changes_detected": len(changes),
                "tables_synced": len(synced_tables),
                "tables_failed": len(failed_tables),
                "synced_tables": synced_tables,
                "failed_tables": failed_tables,
                "sync_timestamp": datetime.now(datetime.UTC).isoformat()
            }
            
            print(f"Incremental sync completed: {len(synced_tables)} tables synced, {len(failed_tables)} failed")
            return result
            
        except Exception as e:
            print(f"Error in incremental table sync: {e}")
            return {"success": False, "error": str(e)}
    
    def get_pipeline_status(self) -> Dict[str, Any]:
        """Get the current status of the pipeline."""
        try:
            status = {
                "pipeline_name": "MongoDB to Delta Pipeline",
                "timestamp": datetime.now(datetime.UTC).isoformat(),
                "components": {
                    "mongodb_converter": self.mongo_converter is not None,
                    "delta_manager": self.delta_manager is not None,
                    "change_detector": self.change_detector is not None,
                    "history_manager": self.history_manager is not None,
                    "spark": self.spark is not None
                },
                "mongodb_connection": {
                    "url": self.mongo_url,
                    "database": self.database_name,
                    "collection": self.collection_name
                },
                "target_table": self.target_table
            }
            
            # Add MongoDB stats if connected
            if self.change_detector and hasattr(self.change_detector, 'client') and self.change_detector.client:
                try:
                    change_stats = self.change_detector.get_change_statistics()
                    status["change_statistics"] = change_stats
                except Exception as e:
                    status["change_statistics"] = {"error": str(e)}
            
            # Add Delta table info if available
            if self.delta_manager and self.spark:
                try:
                    # Extract catalog and schema from target table
                    parts = self.target_table.split('.')
                    if len(parts) >= 2:
                        catalog_schema = '.'.join(parts[:-1])
                        tables = self.delta_manager.list_tables(catalog_schema)
                        status["delta_tables"] = {
                            "count": len(tables),
                            "names": tables
                        }
                except Exception as e:
                    status["delta_tables"] = {"error": str(e)}
            
            return status
            
        except Exception as e:
            print(f"Error getting pipeline status: {e}")
            return {"error": str(e)}
    
    def run_full_pipeline(self, partition_by: List[str] = None,
                          table_properties: Dict[str, str] = None) -> Dict[str, Any]:
        """Run the complete pipeline: full sync + change detection."""
        try:
            print("Starting complete pipeline execution...")
            
            # Step 1: Full sync
            print("Step 1: Full table synchronization")
            full_sync_result = self.sync_all_tables(partition_by, table_properties)
            
            if not full_sync_result.get('success'):
                return {
                    "pipeline_success": False,
                    "step": "full_sync",
                    "error": full_sync_result.get('error'),
                    "timestamp": datetime.now(datetime.UTC).isoformat()
                }
            
            # Step 2: Change detection and incremental sync
            print("Step 2: Change detection and incremental sync")
            incremental_sync_result = self.sync_changed_tables(
                since_timestamp=datetime.now(datetime.UTC) - timedelta(hours=1),
                partition_by=partition_by,
                table_properties=table_properties
            )
            
            # Step 3: Pipeline status
            print("Step 3: Getting pipeline status")
            pipeline_status = self.get_pipeline_status()
            
            # Combine results
            result = {
                "pipeline_success": True,
                "execution_timestamp": datetime.now(datetime.UTC).isoformat(),
                "full_sync": full_sync_result,
                "incremental_sync": incremental_sync_result,
                "pipeline_status": pipeline_status
            }
            
            print("Complete pipeline execution finished successfully")
            return result
            
        except Exception as e:
            print(f"Error in complete pipeline execution: {e}")
            return {
                "pipeline_success": False,
                "error": str(e),
                "timestamp": datetime.now(datetime.UTC).isoformat()
            }
    
    def get_table_history(self, table_name: str, limit: int = 100) -> DataFrame:
        """Get the history of changes for a specific table."""
        try:
            if not self.history_manager:
                raise RuntimeError("History manager not initialized")
            
            return self.history_manager.get_table_history(table_name, limit)
            
        except Exception as e:
            print(f"Error getting table history: {e}")
            return None
    
    def get_change_summary(self, table_name: str, since_timestamp: Optional[datetime] = None) -> Dict[str, Any]:
        """Get a summary of changes for a table."""
        try:
            if not self.history_manager:
                raise RuntimeError("History manager not initialized")
            
            return self.history_manager.get_change_summary(table_name, since_timestamp)
            
        except Exception as e:
            print(f"Error getting change summary: {e}")
            return {"error": str(e)}
