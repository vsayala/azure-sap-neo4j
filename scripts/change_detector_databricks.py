#!/usr/bin/env python3
"""
Change Detection Service for Azure Databricks.
This script monitors MongoDB for changes in specified fields and triggers Delta table updates.
"""

from typing import List, Dict, Any, Optional, Set
from datetime import datetime, timedelta
from bson import ObjectId

# MongoDB imports
try:
    from pymongo import MongoClient
    MONGO_AVAILABLE = True
except ImportError:
    MONGO_AVAILABLE = False
    print("Warning: PyMongo not available. Install with: pip install pymongo")


class ChangeDetectorDatabricks:
    """Monitor MongoDB for changes and trigger Delta table updates in Databricks."""
    
    def __init__(self, mongo_url: str, database_name: str, 
                 collection_name: str = "tables",
                 history_collection: str = "table_history",
                 change_log_collection: str = "change_log"):
        self.mongo_url = mongo_url
        self.database_name = database_name
        self.collection_name = collection_name
        self.history_collection = history_collection
        self.change_log_collection = change_log_collection
        
        # MongoDB client
        self.client = None
        self.database = None
        self.collection = None
        self.history_collection_obj = None
        self.change_log_collection_obj = None
        
        # Change detection settings
        self.fields_to_monitor = [
            "table_tags", "schema_tags", "catalog_tags", "columns",
            "dashboard_tags", "last_altered_by", "data_products", "table_last_altered"
        ]
        
        # Track processed changes to avoid duplicates
        self.processed_changes: Set[str] = set()
        
        if not MONGO_AVAILABLE:
            raise RuntimeError("PyMongo is required but not available")
    
    def connect_mongodb(self) -> bool:
        """Connect to MongoDB."""
        try:
            print(f"Connecting to MongoDB: {self.mongo_url}")
            
            self.client = MongoClient(self.mongo_url)
            self.client.admin.command('ping')
            
            self.database = self.client[self.database_name]
            self.collection = self.database[self.collection_name]
            self.history_collection_obj = self.database[self.history_collection]
            self.change_log_collection_obj = self.database[self.change_log_collection]
            
            print(f"Successfully connected to MongoDB: {self.database_name}")
            return True
            
        except Exception as e:
            print(f"Failed to connect to MongoDB: {e}")
            return False
    
    def disconnect_mongodb(self):
        """Disconnect from MongoDB."""
        if self.client:
            self.client.close()
            print("Disconnected from MongoDB")
    
    def detect_changes(self, since_timestamp: Optional[datetime] = None) -> List[Dict[str, Any]]:
        """Detect changes in monitored fields since a given timestamp."""
        try:
            if not self.collection:
                raise RuntimeError("Not connected to MongoDB. Call connect_mongodb() first.")
            
            if not since_timestamp:
                since_timestamp = datetime.now(datetime.UTC) - timedelta(hours=24)
            
            print(f"Detecting changes since: {since_timestamp}")
            
            query = {
                "table_last_altered": {"$gte": since_timestamp}
            }
            
            changed_docs = list(self.collection.find(query))
            
            if not changed_docs:
                print("No changes detected")
                return []
            
            changes = []
            for doc in changed_docs:
                change_info = self._analyze_document_changes(doc, since_timestamp)
                if change_info:
                    changes.append(change_info)
            
            print(f"Detected {len(changes)} changes in monitored fields")
            return changes
            
        except Exception as e:
            print(f"Error detecting changes: {e}")
            return []
    
    def _analyze_document_changes(self, doc: Dict[str, Any], since_timestamp: datetime) -> Optional[Dict[str, Any]]:
        """Analyze changes in a single document."""
        try:
            doc_id = str(doc.get('_id'))
            table_name = doc.get('table_name', 'Unknown')
            
            if doc_id in self.processed_changes:
                return None
            
            previous_version = self._get_previous_version(doc_id)
            
            field_changes = {}
            has_changes = False
            
            for field in self.fields_to_monitor:
                if field in doc:
                    current_value = doc.get(field)
                    previous_value = previous_version.get(field) if previous_version else None
                    
                    if current_value != previous_value:
                        field_changes[field] = {
                            'previous': previous_value,
                            'current': current_value,
                            'changed_at': doc.get('table_last_altered')
                        }
                        has_changes = True
            
            if not has_changes:
                return None
            
            change_info = {
                'document_id': doc_id,
                'table_name': table_name,
                'change_timestamp': datetime.now(datetime.UTC),
                'field_changes': field_changes,
                'full_document': doc,
                'change_type': 'field_update'
            }
            
            self.processed_changes.add(doc_id)
            return change_info
            
        except Exception as e:
            print(f"Error analyzing document changes: {e}")
            return None
    
    def _get_previous_version(self, doc_id: str) -> Optional[Dict[str, Any]]:
        """Get the previous version of a document from history."""
        try:
            if not self.history_collection_obj:
                return None
            
            history_record = self.history_collection_obj.find_one(
                {"document_id": doc_id},
                sort=[("version_timestamp", -1)]
            )
            
            if history_record:
                return history_record.get('document_data', {})
            
            return None
            
        except Exception as e:
            print(f"Error getting previous version: {e}")
            return None
    
    def log_change(self, change_info: Dict[str, Any]) -> bool:
        """Log a change to the change log collection."""
        try:
            if not self.change_log_collection_obj:
                return False
            
            change_log_entry = {
                'change_id': str(ObjectId()),
                'timestamp': datetime.now(datetime.UTC),
                'change_info': change_info,
                'processed': False,
                'processing_timestamp': None
            }
            
            result = self.change_log_collection_obj.insert_one(change_log_entry)
            
            print(f"Change logged with ID: {result.inserted_id}")
            return True
            
        except Exception as e:
            print(f"Error logging change: {e}")
            return False
    
    def mark_change_processed(self, change_id: str, success: bool = True, 
                             error_message: str = None) -> bool:
        """Mark a change as processed."""
        try:
            if not self.change_log_collection_obj:
                return False
            
            update_data = {
                "processed": True,
                "processing_timestamp": datetime.now(datetime.UTC),
                "processing_success": success
            }
            
            if error_message:
                update_data["error_message"] = error_message
            
            result = self.change_log_collection_obj.update_one(
                {"change_id": change_id},
                {"$set": update_data}
            )
            
            if result.modified_count > 0:
                print(f"Change {change_id} marked as processed")
                return True
            else:
                print(f"Change {change_id} not found for update")
                return False
                
        except Exception as e:
            print(f"Error marking change as processed: {e}")
            return False
    
    def get_pending_changes(self, limit: int = 100) -> List[Dict[str, Any]]:
        """Get pending changes that need to be processed."""
        try:
            if not self.change_log_collection_obj:
                return []
            
            pending_changes = list(
                self.change_log_collection_obj.find(
                    {"processed": False}
                ).sort("timestamp", 1).limit(limit)
            )
            
            print(f"Found {len(pending_changes)} pending changes")
            return pending_changes
            
        except Exception as e:
            print(f"Error getting pending changes: {e}")
            return []
    
    def get_change_statistics(self) -> Dict[str, Any]:
        """Get statistics about changes."""
        try:
            if not self.change_log_collection_obj:
                return {}
            
            total_changes = self.change_log_collection_obj.count_documents({})
            processed_changes = self.change_log_collection_obj.count_documents({"processed": True})
            pending_changes = self.change_log_collection_obj.count_documents({"processed": False})
            successful_changes = self.change_log_collection_obj.count_documents({
                "processed": True,
                "processing_success": True
            })
            failed_changes = self.change_log_collection_obj.count_documents({
                "processed": True,
                "processing_success": False
            })
            
            stats = {
                'total_changes': total_changes,
                'processed_changes': processed_changes,
                'pending_changes': pending_changes,
                'successful_changes': successful_changes,
                'failed_changes': failed_changes,
                'processing_rate': (processed_changes / total_changes * 100) if total_changes > 0 else 0,
                'success_rate': (successful_changes / processed_changes * 100) if processed_changes > 0 else 0
            }
            
            return stats
            
        except Exception as e:
            print(f"Error getting change statistics: {e}")
            return {}
