#!/usr/bin/env python3
"""
MongoDB to Spark DataFrame conversion script for Azure Databricks.
This script connects to MongoDB, queries documents, and converts them to Spark DataFrames.
"""

from typing import List, Dict, Any
from datetime import datetime

# Databricks imports
try:
    from pyspark.sql import SparkSession, DataFrame
    SPARK_AVAILABLE = True
except ImportError:
    SPARK_AVAILABLE = False
    print("Warning: PySpark not available. This script is designed for Databricks environment.")

# MongoDB imports
try:
    from pymongo import MongoClient
    MONGO_AVAILABLE = True
except ImportError:
    MONGO_AVAILABLE = False
    print("Warning: PyMongo not available. Install with: pip install pymongo")


class MongoDBToSparkConverter:
    """Convert MongoDB documents to Spark DataFrames for Databricks."""
    
    def __init__(self, mongo_url: str, database_name: str, collection_name: str):
        self.mongo_url = mongo_url
        self.database_name = database_name
        self.collection_name = collection_name
        self.client = None
        self.database = None
        self.collection = None
        
        if not MONGO_AVAILABLE:
            raise RuntimeError("PyMongo is required but not available")
        if not SPARK_AVAILABLE:
            raise RuntimeError("PySpark is required but not available")
    
    def connect_mongodb(self) -> bool:
        """Connect to MongoDB."""
        try:
            print(f"Connecting to MongoDB: {self.mongo_url}")
            self.client = MongoClient(self.mongo_url)
            self.client.admin.command('ping')
            self.database = self.client[self.database_name]
            self.collection = self.database[self.collection_name]
            print(f"Connected to MongoDB: {self.database_name}.{self.collection_name}")
            return True
        except Exception as e:
            print(f"Failed to connect to MongoDB: {e}")
            return False
    
    def disconnect_mongodb(self):
        """Disconnect from MongoDB."""
        if self.client:
            self.client.close()
            print("Disconnected from MongoDB")
    
    def query_documents(self, query: Dict[str, Any] = None, limit: int = None) -> List[Dict[str, Any]]:
        """Query documents from MongoDB collection."""
        try:
            if not self.collection:
                raise RuntimeError("Not connected to MongoDB. Call connect_mongodb() first.")
            
            print(f"Querying documents from collection: {self.collection_name}")
            
            if limit:
                cursor = self.collection.find(query or {}, limit=limit)
            else:
                cursor = self.collection.find(query or {})
            
            documents = list(cursor)
            print(f"Retrieved {len(documents)} documents from MongoDB")
            return documents
            
        except Exception as e:
            print(f"Error querying documents: {e}")
            return []
    
    def convert_to_spark_dataframe(self, documents: List[Dict[str, Any]], spark: SparkSession) -> DataFrame:
        """Convert MongoDB documents to Spark DataFrame."""
        try:
            if not documents:
                print("No documents to convert")
                return None
            
            print(f"Converting {len(documents)} documents to Spark DataFrame")
            
            # Convert ObjectId to string for JSON serialization
            processed_docs = []
            for doc in documents:
                processed_doc = {}
                for key, value in doc.items():
                    if key == '_id':
                        processed_doc[key] = str(value)
                    elif isinstance(value, datetime):
                        processed_doc[key] = value.isoformat()
                    else:
                        processed_doc[key] = value
                processed_docs.append(processed_doc)
            
            # Create DataFrame from documents
            df = spark.createDataFrame(processed_docs)
            
            print(f"Created Spark DataFrame: {df.count()} rows, {len(df.columns)} columns")
            return df
            
        except Exception as e:
            print(f"Error converting to Spark DataFrame: {e}")
            return None
