# MongoDB to Delta Pipeline - Azure Databricks Setup

This project provides a complete pipeline for synchronizing MongoDB data to Azure Delta tables using Azure Databricks. The system monitors specific fields for changes and automatically creates/overwrites Delta tables based on MongoDB updates.

## 🎯 **What This Pipeline Does**

1. **Connects to MongoDB** using connection string, database, and collection
2. **Monitors specific fields** for changes:
   - `table_tags`, `schema_tags`, `catalog_tags`
   - `columns`, `dashboard_tags`, `last_altered_by`
   - `data_products`, `table_last_altered`
3. **Converts MongoDB documents** to Spark DataFrames
4. **Creates/overwrites Delta tables** in Azure Databricks
5. **Maintains complete history** and change tracking
6. **Runs directly in Databricks notebooks** for immediate feedback

## 🏗️ **Architecture Overview**

```
MongoDB → Change Detection → Spark DataFrame → Delta Table
    ↓              ↓              ↓              ↓
  Document    Field Monitor   Data Convert   Table Create/
  Changes     & History       to Spark      Overwrite
```

## 📁 **Project Structure**

```
mongodb-to-delta-pipeline/
├── scripts/                          # Core Python modules
│   ├── mongodb_to_spark.py          # MongoDB connection & DataFrame conversion
│   ├── delta_table_manager.py       # Delta table management
│   ├── change_detector_databricks.py # Change detection service
│   ├── delta_history_manager.py     # Delta history table management
│   └── mongodb_to_delta_pipeline.py # Main orchestration
├── requirements.txt                  # Python dependencies
└── README-databricks.md             # This file
```

## 🚀 **Quick Start in Databricks**

### **Step 1: Upload Scripts to DBFS**

1. **Create directory structure in DBFS:**
   ```bash
   # In Databricks notebook or terminal
   dbutils.fs.mkdirs("/FileStore/scripts/mongodb-to-delta")
   ```

2. **Upload Python scripts:**
   ```python
   # Upload each script file
   dbutils.fs.put("/FileStore/scripts/mongodb-to-delta/mongodb_to_spark.py", 
                   open("mongodb_to_spark.py").read(), True)
   dbutils.fs.put("/FileStore/scripts/mongodb-to-delta/delta_table_manager.py", 
                   open("delta_table_manager.py").read(), True)
   dbutils.fs.put("/FileStore/scripts/mongodb-to-delta/change_detector_databricks.py", 
                   open("change_detector_databricks.py").read(), True)
   dbutils.fs.put("/FileStore/scripts/mongodb-to-delta/delta_history_manager.py", 
                   open("delta_history_manager.py").read(), True)
   dbutils.fs.put("/FileStore/scripts/mongodb-to-delta/mongodb_to_delta_pipeline.py", 
                   open("mongodb_to_delta_pipeline.py").read(), True)
   ```

### **Step 2: Install Dependencies**

```python
# Install required packages
%pip install pymongo==4.6.0 python-dotenv==1.0.0 pyyaml==6.0.1
```

### **Step 3: Run the Pipeline**

```python
# Import and run the pipeline
from mongodb_to_delta_pipeline import MongoDBToDeltaPipeline

# Initialize pipeline with fully qualified table name
pipeline = MongoDBToDeltaPipeline(
    mongo_url="mongodb://your-mongodb-url:27017",
    database_name="data_catalog",
    collection_name="tables",
    target_table="your_catalog.your_schema.tables_sync"  # Full table path
)

# Initialize with Spark session
pipeline.initialize_spark(spark)

# Run full sync
result = pipeline.run_full_pipeline()
print(result)
```

## 🔧 **Configuration Options**

### **MongoDB Connection**

```python
# Connection string examples
mongo_url = "mongodb://localhost:27017"                    # Local
mongo_url = "mongodb://user:pass@host:27017/db"          # With auth
mongo_url = "mongodb+srv://user:pass@cluster.mongodb.net" # Atlas
```

### **Target Table Names**

```python
# Use fully qualified table names (recommended)
target_table = "hive_metastore.default.tables_sync"        # Default catalog
target_table = "your_catalog.your_schema.tables_sync"      # Unity Catalog
target_table = "bronze.data_catalog.tables"                # Medallion architecture

# Examples for different environments
target_table = "dev.data_engineering.tables_sync"          # Development
target_table = "prod.data_warehouse.tables_sync"           # Production
target_table = "test.bronze.tables_sync"                   # Testing
```

### **Delta Table Settings**

```python
# Partitioning
partition_by = ["medallion_layer", "table_type", "catalog"]

# Table properties
table_properties = {
    "delta.autoOptimize.optimizeWrite": "true",
    "delta.autoOptimize.autoCompact": "true",
    "delta.enableChangeDataFeed": "true"
}
```

### **Change Detection Settings**

```python
# Fields to monitor (configurable)
fields_to_monitor = [
    "table_tags", "schema_tags", "catalog_tags",
    "columns", "dashboard_tags", "last_altered_by",
    "data_products", "table_last_altered"
]

# Change detection interval
since_timestamp = datetime.now(datetime.UTC) - timedelta(hours=24)
```

## 📊 **Monitoring and Output**

### **Pipeline Status**

```python
# Get comprehensive status
status = pipeline.get_pipeline_status()
print(f"Components: {status['components']}")
print(f"MongoDB: {status['mongodb_connection']}")
print(f"Target Table: {status['target_table']}")
print(f"Delta Tables: {status['delta_tables']}")
```

### **Change Statistics**

```python
# Get change detection stats
stats = pipeline.change_detector.get_change_statistics()
print(f"Total changes: {stats['total_changes']}")
print(f"Pending changes: {stats['pending_changes']}")
print(f"Success rate: {stats['success_rate']:.1f}%")
```

### **Delta Table Information**

```python
# List all tables in a catalog/schema
catalog_schema = "your_catalog.your_schema"
tables = pipeline.delta_manager.list_tables(catalog_schema)
print(f"Available tables: {tables}")

# Get table details
table_info = pipeline.delta_manager.get_table_info("your_catalog.your_schema.tables_sync")
print(f"Table schema: {table_info['columns']}")
```

## 🔄 **Running Modes**

### **Full Sync Mode**

```python
# Sync all tables from MongoDB
result = pipeline.sync_all_tables(
    partition_by=["medallion_layer", "table_type"],
    table_properties={"delta.autoOptimize.optimizeWrite": "true"}
)
```

## 📚 **Delta History Tables with Versioning**

The pipeline automatically creates and maintains **Delta history tables** that track all changes with complete versioning:

### **History Table Structure**

Each history table includes these versioning columns:

- **`_history_id`** - Unique identifier for each history record
- **`_version_number`** - Sequential version number for tracking changes
- **`_change_timestamp`** - When the change occurred
- **`_change_type`** - Type of change (INSERT, UPDATE, DELETE, FULL_SYNC)
- **`_change_reason`** - Reason for the change
- **`_changed_by`** - Who made the change
- **`_change_summary`** - Summary of what changed
- **`_source_system`** - Source system (e.g., "mongodb")
- **`_processing_timestamp`** - When processed by pipeline
- **`_is_latest_version`** - Flag for the most recent version

### **Automatic History Tracking**

```python
# History tables are created automatically during sync
# Each change gets a unique version number
# Complete audit trail is maintained

# View change history
history_df = pipeline.get_table_history("your_catalog.your_schema.tables_sync", limit=100)
display(history_df)

# Get specific version (function removed - not used in pipeline)
# version_df = pipeline.get_version_history("your_catalog.your_schema.tables_sync", version_number=5)

# Get change summary
summary = pipeline.get_change_summary("your_catalog.your_schema.tables_sync")
print(f"Total changes: {summary['total_changes']}")
```

### **History Table Benefits**

1. **Complete Audit Trail** - Every change is tracked with versioning
2. **Time Travel** - Access data from any point in time
3. **Change Analysis** - Understand what changed, when, and why
4. **Performance Optimized** - Z-ORDER indexing for fast queries
5. **Automatic Cleanup** - Manage storage while preserving latest versions

### **Incremental Sync Mode**

```python
# Sync only changed tables
result = pipeline.sync_changed_tables(
    since_timestamp=datetime.now(datetime.UTC) - timedelta(hours=6),
    partition_by=["medallion_layer"]
)
```

### **Complete Pipeline**

```python
# Run full pipeline (full sync + change detection)
result = pipeline.run_full_pipeline(
    partition_by=["medallion_layer", "table_type"]
)
```

## 🚨 **Error Handling and Output**

### **Immediate Feedback**

All operations provide immediate output in your Databricks notebook:

```python
# Example output you'll see:
# Connecting to MongoDB: mongodb://your-url:27017
# Connected to MongoDB: data_catalog.tables
# Creating Delta table: your_catalog.your_schema.tables_sync
# Successfully created Delta table: your_catalog.your_schema.tables_sync
# Table created with 25 columns
# Creating history table: your_catalog.your_schema.tables_sync_history for base table: your_catalog.your_schema.tables_sync
# Successfully created history table: your_catalog.your_schema.tables_sync_history
# Successfully appended 1000 records to history table
# Full sync completed successfully: 1000 rows
```

### **Error Recovery**

```python
# Check for failed changes
failed_changes = pipeline.change_detector.get_pending_changes()
for change in failed_changes:
    if not change.get('processing_success', True):
        print(f"Failed change: {change['change_id']}")
        print(f"Error: {change.get('error_message')}")
        
        # Retry processing
        pipeline.change_detector.mark_change_processed(
            change['change_id'], 
            success=False, 
            error_message="Retry attempt"
        )
```

## 📈 **Performance Optimization**

### **Spark Configuration**

```python
# Recommended Spark settings for your cluster
spark.conf.set("spark.databricks.delta.preview.enabled", "true")
spark.conf.set("spark.databricks.delta.merge.repartitionBeforeWrite.enabled", "true")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

### **Partitioning Strategy**

```python
# Recommended partitioning for table metadata
partition_by = [
    "medallion_layer",    # Bronze/Silver/Gold
    "table_type",         # Table type
    "catalog"             # Data catalog
]
```

### **Data Cleanup**

```python
# Clean up old change logs (function removed - not used in pipeline)
# pipeline.cleanup_old_data(days_to_keep=30)
```

## 🔐 **Security Considerations**

### **MongoDB Authentication**

```python
# Use environment variables for credentials
import os
mongo_url = os.getenv('MONGODB_URI')
database_name = os.getenv('MONGODB_DATABASE')

# Or use Databricks secrets
mongo_url = dbutils.secrets.get("mongodb", "connection_string")
```

### **Databricks Access Control**

```python
# Ensure proper permissions for your Unity Catalog
# You need CREATE, MODIFY, and SELECT permissions on your catalog and schema
# Example: CREATE TABLE, INSERT, UPDATE, DELETE, SELECT on your_catalog.your_schema
```

## 🧪 **Testing and Validation**

### **Test MongoDB Connection**

```python
# Test connectivity
if pipeline.connect_mongodb():
    print("✅ MongoDB connection successful")
    
    # Test basic operations
    stats = pipeline.mongo_converter.get_collection_stats()
    print(f"Collection has {stats['document_count']} documents")
    
    pipeline.disconnect_mongodb()
else:
    print("❌ MongoDB connection failed")
```

### **Validate Delta Tables**

```python
# Check table creation
table_name = "your_catalog.your_schema.tables_sync"
if pipeline.delta_manager.table_exists(table_name):
    table_info = pipeline.delta_manager.get_table_info(table_name)
    print(f"✅ Table {table_name} created successfully")
    print(f"Columns: {table_info['columns']}")
else:
    print(f"❌ Table {table_name} not found")
```

### **Test Change Detection**

```python
# Test change detection
changes = pipeline.change_detector.detect_changes(
    since_timestamp=datetime.now(datetime.UTC) - timedelta(hours=1)
)
print(f"Detected {len(changes)} changes in the last hour")
```

## 📚 **Example Use Cases**

### **Daily Full Sync**

```python
# Run every day at 2 AM
# Set up a Databricks job or run manually
result = pipeline.run_full_pipeline(
    partition_by=["medallion_layer", "table_type"]
)
```

### **Hourly Change Monitoring**

```python
# Run every hour
# Set up a Databricks job or run manually
result = pipeline.sync_changed_tables(
    since_timestamp=datetime.now(datetime.UTC) - timedelta(hours=1)
)
```

### **On-Demand Sync**

```python
# Manual execution
pipeline.initialize_spark(spark)
pipeline.connect_mongodb()

# Sync specific tables
result = pipeline.sync_all_tables()
print(f"Sync result: {result}")

pipeline.disconnect_mongodb()
```

## 🆘 **Troubleshooting**

### **Common Issues**

1. **Import Errors**
   ```
   ❌ Error importing custom modules
   Solution: Ensure scripts are uploaded to /dbfs/FileStore/scripts/mongodb-to-delta/
   ```

2. **MongoDB Connection Failed**
   ```
   ❌ Failed to connect to MongoDB
   Solution: Check connection string, network access, and credentials
   ```

3. **Delta Table Creation Failed**
   ```
   ❌ Table creation/overwrite failed
   Solution: Check permissions, catalog/schema access, and cluster configuration
   ```

4. **Memory Issues**
   ```
   ❌ Out of memory during DataFrame conversion
   Solution: Increase cluster size or optimize data processing
   ```

### **Debug Commands**

```python
# Check pipeline status
status = pipeline.get_pipeline_status()
print(json.dumps(status, indent=2, default=str))

# Check MongoDB connection
if pipeline.connect_mongodb():
    stats = pipeline.mongo_converter.get_collection_stats()
    print(f"MongoDB stats: {stats}")
    pipeline.disconnect_mongodb()

# List Delta tables
catalog_schema = "your_catalog.your_schema"
tables = pipeline.delta_manager.list_tables(catalog_schema)
print(f"Available tables: {tables}")

# Check change detection
changes = pipeline.change_detector.get_pending_changes()
print(f"Pending changes: {len(changes)}")
```

## 📞 **Support and Next Steps**

### **Getting Help**

1. **Check the notebook output** for immediate feedback
2. **Verify configuration** parameters and connection strings
3. **Test connectivity** step by step
4. **Review error messages** for specific failure reasons

### **Next Steps**

1. **Customize the pipeline** for your specific MongoDB schema
2. **Adjust partitioning** based on your data patterns
3. **Set up monitoring** and alerting for job failures
4. **Optimize performance** based on data volume and update frequency
5. **Implement data quality** checks and validation rules

### **Contributing**

This pipeline is designed to be extensible. You can:

- Add new field monitoring rules
- Implement custom data transformations
- Add data quality validation
- Create additional Delta table formats
- Integrate with other data sources

---

**Happy Data Engineering! 🚀**
