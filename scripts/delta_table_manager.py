#!/usr/bin/env python3
"""
Delta Table Manager for Azure Databricks.
This script manages Delta tables including creation, overwriting, and schema management.
"""

from typing import List, Dict, Any

# Databricks imports
try:
    from pyspark.sql import SparkSession, DataFrame
    SPARK_AVAILABLE = True
except ImportError:
    SPARK_AVAILABLE = False
    print("Warning: PySpark not available. This script is designed for Databricks environment.")


class DeltaTableManager:
    """Manage Delta tables in Azure Databricks."""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        
        if not SPARK_AVAILABLE:
            raise RuntimeError("PySpark is required but not available")
    
    def table_exists(self, table_name: str) -> bool:
        """Check if a Delta table exists."""
        try:
            result = self.spark.sql(f"SHOW TABLES IN {table_name}")
            return result.count() > 0
            
        except Exception as e:
            print(f"Error checking if table exists: {e}")
            return False
    
    def get_table_info(self, table_name: str) -> Dict[str, Any]:
        """Get information about a Delta table."""
        try:
            if not self.table_exists(table_name):
                return {"error": "Table does not exist"}
            
            # Get table details
            table_info = self.spark.sql(f"DESCRIBE TABLE {table_name}")
            
            # Get table properties
            properties = self.spark.sql(f"SHOW TBLPROPERTIES {table_name}")
            
            # Get table schema
            schema = self.spark.table(table_name).schema
            
            info = {
                "table_name": table_name,
                "exists": True,
                "columns": [field.name for field in schema.fields],
                "schema_json": schema.json(),
                "properties": {}
            }
            
            # Convert properties to dict
            for row in properties.collect():
                if row.key and row.value:
                    info["properties"][row.key] = row.value
            
            return info
            
        except Exception as e:
            print(f"Error getting table info: {e}")
            return {"error": str(e)}
    
    def create_table_from_dataframe(self, df: DataFrame, table_name: str, 
                                   partition_by: List[str] = None, 
                                   table_properties: Dict[str, str] = None) -> bool:
        """Create a Delta table from a Spark DataFrame."""
        try:
            if not df:
                print("DataFrame is required")
                return False
            
            if self.table_exists(table_name):
                print(f"Table {table_name} already exists. Use overwrite_table() instead.")
                return False
            
            print(f"Creating Delta table: {table_name}")
            
            # Prepare write options
            write_options = {
                "format": "delta",
                "mode": "errorIfExists"
            }
            
            # Add partitioning if specified
            if partition_by:
                write_options["partitionBy"] = partition_by
                print(f"Partitioning by: {partition_by}")
            
            # Write DataFrame to Delta table
            writer = df.write.options(**write_options)
            
            # Add table properties if specified
            if table_properties:
                for key, value in table_properties.items():
                    writer = writer.option(key, value)
            
            # Execute write
            writer.saveAsTable(table_name)
            
            print(f"Successfully created Delta table: {table_name}")
            
            # Verify table creation
            if self.table_exists(table_name):
                table_info = self.get_table_info(table_name)
                print(f"Table created with {len(table_info.get('columns', []))} columns")
                return True
            else:
                print("Table creation verification failed")
                return False
                
        except Exception as e:
            print(f"Error creating Delta table: {e}")
            return False
    
    def overwrite_table(self, df: DataFrame, table_name: str, 
                       partition_by: List[str] = None,
                       table_properties: Dict[str, str] = None) -> bool:
        """Overwrite an existing Delta table with new data."""
        try:
            if not df:
                print("DataFrame is required")
                return False
            
            if not self.table_exists(table_name):
                print(f"Table {table_name} does not exist. Use create_table_from_dataframe() instead.")
                return False
            
            print(f"Overwriting Delta table: {table_name}")
            
            # Prepare write options
            write_options = {
                "format": "delta",
                "mode": "overwrite"
            }
            
            # Add partitioning if specified
            if partition_by:
                write_options["partitionBy"] = partition_by
                print(f"Partitioning by: {partition_by}")
            
            # Write DataFrame to Delta table
            writer = df.write.options(**write_options)
            
            # Add table properties if specified
            if table_properties:
                for key, value in table_properties.items():
                    writer = writer.option(key, value)
            
            # Execute write
            writer.saveAsTable(table_name)
            
            print(f"Successfully overwrote Delta table: {table_name}")
            
            # Verify table update
            table_info = self.get_table_info(table_name)
            row_count = self.spark.table(table_name).count()
            print(f"Table updated with {row_count} rows and {len(table_info.get('columns', []))} columns")
            
            return True
                
        except Exception as e:
            print(f"Error overwriting Delta table: {e}")
            return False
    
    def create_or_overwrite_table(self, df: DataFrame, table_name: str,
                                 partition_by: List[str] = None,
                                 table_properties: Dict[str, str] = None) -> bool:
        """Create a Delta table if it doesn't exist, or overwrite if it does."""
        try:
            if self.table_exists(table_name):
                print(f"Table {table_name} exists, overwriting...")
                return self.overwrite_table(df, table_name, partition_by, table_properties)
            else:
                print(f"Table {table_name} does not exist, creating...")
                return self.create_table_from_dataframe(df, table_name, partition_by, table_properties)
                
        except Exception as e:
            print(f"Error in create_or_overwrite_table: {e}")
            return False
    
    def list_tables(self, catalog_schema: str) -> List[str]:
        """List all tables in the specified catalog and schema."""
        try:
            result = self.spark.sql(f"SHOW TABLES IN {catalog_schema}")
            tables = [row.tableName for row in result.collect()]
            print(f"Found {len(tables)} tables in {catalog_schema}")
            return tables
            
        except Exception as e:
            print(f"Error listing tables: {e}")
            return []
