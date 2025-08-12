#!/usr/bin/env python3
"""
Delta History Manager for Azure Databricks.
This module creates and maintains history tables in Delta format to track all changes
with versioning and change tracking capabilities.
"""

from typing import List, Dict, Any, Optional
from datetime import datetime

# Databricks imports
try:
    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql.types import StructType, StructField, StringType, TimestampType, LongType
    from pyspark.sql.functions import col, lit, current_timestamp, monotonically_increasing_id
    SPARK_AVAILABLE = True
except ImportError:
    SPARK_AVAILABLE = False
    print("Warning: PySpark not available. This script is designed for Databricks environment.")


class DeltaHistoryManager:
    """Manage Delta history tables for tracking changes with versioning."""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        
        if not SPARK_AVAILABLE:
            raise RuntimeError("PySpark is required but not available")
    
    def create_history_table(self, base_table_name: str, history_table_name: str = None) -> bool:
        """Create a history table for tracking changes to a base table."""
        try:
            if not history_table_name:
                history_table_name = f"{base_table_name}_history"
            
            print(f"Creating history table: {history_table_name} for base table: {base_table_name}")
            
            # Check if base table exists
            if not self._table_exists(base_table_name):
                print(f"Base table {base_table_name} does not exist")
                return False
            
            # Check if history table already exists
            if self._table_exists(history_table_name):
                print(f"History table {history_table_name} already exists")
                return True
            
            # Get base table schema
            base_schema = self.spark.table(base_table_name).schema
            
            # Create history table schema with additional versioning columns
            history_schema = self._create_history_schema(base_schema)
            
            # Create empty history table
            empty_df = self.spark.createDataFrame([], history_schema)
            
            # Write to Delta table
            empty_df.write \
                .format("delta") \
                .mode("errorIfExists") \
                .option("delta.enableChangeDataFeed", "true") \
                .saveAsTable(history_table_name)
            
            print(f"Successfully created history table: {history_table_name}")
            
            # Add table properties for better performance
            self._add_history_table_properties(history_table_name)
            
            return True
            
        except Exception as e:
            print(f"Error creating history table: {e}")
            return False
    
    def _create_history_schema(self, base_schema: StructType) -> StructType:
        """Create schema for history table with versioning columns."""
        # Start with base schema fields
        history_fields = list(base_schema.fields)
        
        # Add versioning and tracking columns
        versioning_fields = [
            StructField("_history_id", LongType(), False),  # Unique history record ID
            StructField("_version_number", LongType(), False),  # Version number for this record
            StructField("_change_timestamp", TimestampType(), False),  # When the change occurred
            StructField("_change_type", StringType(), False),  # Type of change (INSERT, UPDATE, DELETE)
            StructField("_change_reason", StringType(), True),  # Reason for change
            StructField("_changed_by", StringType(), True),  # Who made the change
            StructField("_change_summary", StringType(), True),  # Summary of what changed
            StructField("_source_system", StringType(), True),  # Source system (e.g., "mongodb")
            StructField("_processing_timestamp", TimestampType(), False),  # When processed by pipeline
            StructField("_is_latest_version", StringType(), False),  # Flag for latest version
        ]
        
        # Combine base fields with versioning fields
        all_fields = versioning_fields + history_fields
        
        return StructType(all_fields)
    
    def _add_history_table_properties(self, history_table_name: str):
        """Add performance and tracking properties to history table."""
        try:
            # Add table properties for better performance and tracking
            self.spark.sql(f"""
                ALTER TABLE {history_table_name} 
                SET TBLPROPERTIES (
                    'delta.enableChangeDataFeed' = 'true',
                    'delta.autoOptimize.optimizeWrite' = 'true',
                    'delta.autoOptimize.autoCompact' = 'true',
                    'delta.minReaderVersion' = '2',
                    'delta.minWriterVersion' = '5',
                    'table.description' = 'History table for tracking changes with versioning'
                )
            """)
            
            # Create indexes for better query performance
            self._create_history_indexes(history_table_name)
            
        except Exception as e:
            print(f"Could not add table properties: {e}")
    
    def _create_history_indexes(self, history_table_name: str):
        """Create indexes on history table for better query performance."""
        try:
            # Create Z-ORDER index on commonly queried columns
            self.spark.sql(f"""
                OPTIMIZE {history_table_name} 
                ZORDER BY (_version_number, _change_timestamp, _change_type)
            """)
            
            print(f"Created Z-ORDER index on history table: {history_table_name}")
            
        except Exception as e:
            print(f"Could not create indexes: {e}")
    
    def append_to_history(self, base_table_name: str, change_data: DataFrame, 
                         change_type: str = "UPDATE", change_reason: str = None,
                         changed_by: str = None, change_summary: str = None) -> bool:
        """Append change data to the history table."""
        try:
            history_table_name = f"{base_table_name}_history"
            
            if not self._table_exists(history_table_name):
                print(f"History table {history_table_name} does not exist")
                return False
            
            print(f"Appending {change_data.count()} records to history table: {history_table_name}")
            
            # Get current max version number for this table
            max_version = self._get_max_version_number(history_table_name, base_table_name)
            
            # Add versioning columns to change data
            history_data = self._add_versioning_columns(
                change_data, 
                max_version + 1, 
                change_type, 
                change_reason, 
                changed_by, 
                change_summary
            )
            
            # Append to history table
            history_data.write \
                .format("delta") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .saveAsTable(history_table_name)
            
            # Update the is_latest_version flag
            self._update_latest_version_flags(history_table_name, base_table_name)
            
            print(f"Successfully appended {change_data.count()} records to history table")
            return True
            
        except Exception as e:
            print(f"Error appending to history table: {e}")
            return False
    
    def _add_versioning_columns(self, df: DataFrame, start_version: int, 
                               change_type: str, change_reason: str, 
                               changed_by: str, change_summary: str) -> DataFrame:
        """Add versioning columns to the DataFrame."""
        try:
            # Add versioning columns
            df_with_versioning = df \
                .withColumn("_history_id", monotonically_increasing_id()) \
                .withColumn("_version_number", lit(start_version) + monotonically_increasing_id()) \
                .withColumn("_change_timestamp", current_timestamp()) \
                .withColumn("_change_type", lit(change_type)) \
                .withColumn("_change_reason", lit(change_reason)) \
                .withColumn("_changed_by", lit(changed_by)) \
                .withColumn("_change_summary", lit(change_summary)) \
                .withColumn("_source_system", lit("mongodb")) \
                .withColumn("_processing_timestamp", current_timestamp()) \
                .withColumn("_is_latest_version", lit("Y"))
            
            return df_with_versioning
            
        except Exception as e:
            print(f"Error adding versioning columns: {e}")
            return df
    
    def _get_max_version_number(self, history_table_name: str, base_table_name: str) -> int:
        """Get the maximum version number for a specific base table."""
        try:
            # Query the history table for max version
            result = self.spark.sql(f"""
                SELECT COALESCE(MAX(_version_number), 0) as max_version
                FROM {history_table_name}
                WHERE table_name = '{base_table_name.split('.')[-1]}' OR _source_system = 'mongodb'
            """)
            
            max_version = result.collect()[0]["max_version"]
            return int(max_version) if max_version else 0
            
        except Exception as e:
            print(f"Could not get max version number: {e}")
            return 0
    
    def _update_latest_version_flags(self, history_table_name: str, base_table_name: str):
        """Update the is_latest_version flag to mark only the most recent version as latest."""
        try:
            # First, set all records to not latest
            self.spark.sql(f"""
                UPDATE {history_table_name}
                SET _is_latest_version = 'N'
                WHERE table_name = '{base_table_name.split('.')[-1]}' OR _source_system = 'mongodb'
            """)
            
            # Then, set only the most recent version to latest
            self.spark.sql(f"""
                UPDATE {history_table_name}
                SET _is_latest_version = 'Y'
                WHERE _version_number = (
                    SELECT MAX(_version_number)
                    FROM {history_table_name} h2
                    WHERE (h2.table_name = '{base_table_name.split('.')[-1]}' OR h2._source_system = 'mongodb')
                )
            """)
            
            print(f"Updated latest version flags for {base_table_name}")
            
        except Exception as e:
            print(f"Could not update latest version flags: {e}")
    
    def get_table_history(self, base_table_name: str, limit: int = 100) -> DataFrame:
        """Get the history of changes for a specific table."""
        try:
            history_table_name = f"{base_table_name}_history"
            
            if not self._table_exists(history_table_name):
                print(f"History table {history_table_name} does not exist")
                return None
            
            # Query history table
            history_df = self.spark.sql(f"""
                SELECT *
                FROM {history_table_name}
                WHERE table_name = '{base_table_name.split('.')[-1]}' OR _source_system = 'mongodb'
                ORDER BY _version_number DESC
                LIMIT {limit}
            """)
            
            print(f"Retrieved {history_df.count()} history records for {base_table_name}")
            return history_df
            
        except Exception as e:
            print(f"Error getting table history: {e}")
            return None
    
    def get_change_summary(self, base_table_name: str, 
                          since_timestamp: Optional[datetime] = None) -> Dict[str, Any]:
        """Get a summary of changes for a table."""
        try:
            history_table_name = f"{base_table_name}_history"
            
            if not self._table_exists(history_table_name):
                return {"error": "History table does not exist"}
            
            # Build query
            query = f"""
                SELECT 
                    COUNT(*) as total_changes,
                    COUNT(CASE WHEN _change_type = 'INSERT' THEN 1 END) as inserts,
                    COUNT(CASE WHEN _change_type = 'UPDATE' THEN 1 END) as updates,
                    COUNT(CASE WHEN _change_type = 'DELETE' THEN 1 END) as deletes,
                    MIN(_change_timestamp) as first_change,
                    MAX(_change_timestamp) as last_change,
                    COUNT(CASE WHEN _is_latest_version = 'Y' THEN 1 END) as current_versions
                FROM {history_table_name}
                WHERE table_name = '{base_table_name.split('.')[-1]}' OR _source_system = 'mongodb'
            """
            
            if since_timestamp:
                query += f" AND _change_timestamp >= '{since_timestamp.isoformat()}'"
            
            # Execute query
            result = self.spark.sql(query)
            summary = result.collect()[0]
            
            return {
                "table_name": base_table_name,
                "total_changes": summary["total_changes"],
                "inserts": summary["inserts"],
                "updates": summary["updates"],
                "deletes": summary["deletes"],
                "first_change": summary["first_change"],
                "last_change": summary["last_change"],
                "current_versions": summary["current_versions"]
            }
            
        except Exception as e:
            print(f"Error getting change summary: {e}")
            return {"error": str(e)}
    
    def _table_exists(self, table_name: str) -> bool:
        """Check if a table exists."""
        try:
            result = self.spark.sql(f"SHOW TABLES IN {table_name}")
            return result.count() > 0
        except Exception:
            return False
