import datetime
import json
from typing import Any, Dict
import boto3
from botocore.exceptions import ClientError
from fastapi import UploadFile
from pyspark.sql.functions import col, lit
from pyspark.sql.types import StructType
from pyspark import RDD
from siesta.model.StorageModel import MetaData, hash_str, ConstraintEntry
from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.streaming.query import StreamingQuery
from siesta.core.interfaces import StorageManager
from siesta.model.StorageModel import MetaData, hash_str
from siesta.model.DataModel import Event, EventConfig, Last_Checked_table_schema, EventPair, count_table_schema, Trace_metadata_table_schema
from siesta.core.config import get_system_config
import siesta.core.sparkManager as SparkManager
from siesta.core.taskManager import uncancellable
from delta.tables import DeltaTable
from py4j.protocol import Py4JJavaError
from pyspark.errors import AnalysisException

import logging
logger = logging.getLogger(__name__)


def _is_missing_table(error: Exception) -> bool:
    """Whether a read failed because the table, or its bucket, does not exist."""
    if isinstance(error, AnalysisException):
        return error.getCondition() in ("PATH_NOT_FOUND", "DELTA_TABLE_NOT_FOUND")
    return isinstance(error, Py4JJavaError) and "UnknownStoreException" in str(error.java_exception)


class S3Manager(StorageManager):
    
    """
    S3-based implementation of the StorageManager interface.
    
    This class handles all I/O operations with S3 storage using Spark for distributed processing.
    It manages the various tables (Pairs Index, Sequence, activity_index, Active pairs, Count, Metadata) stored
    as Parquet files in S3.
    """
    
    name = "S3 Storage Manager"
    version = "1.0.0"
    type = "s3"

    spark: SparkSession | None
    config: Dict[str, Any]
    s3_client: boto3.Session.client

    # Canonical table names exposed for ad-hoc administrative access, mapped to the
    # MetaData path property and Spark file format used to read them.
    _ADMIN_TABLES: Dict[str, tuple] = {
        "sequence_table": ("sequence_table_path", "delta"),
        "activity_index": ("activity_index_path", "delta"),
        "pairs_index": ("pairs_index_path", "delta"),
        "count_table": ("count_table_path", "delta"),
        "metadata_table": ("metadata_table_path", "delta"),
        "last_checked_table": ("last_checked_table_path", "delta"),
        "trace_metadata_table": ("trace_metadata_table_path", "delta"),
        "all_activity_pairs": ("all_activity_pairs_path", "delta"),
        "positional_constraints": ("positional_constraints_path", "parquet"),
        "existential_constraints": ("existential_constraints_path", "parquet"),
        "ordered_constraints": ("ordered_constraints_path", "parquet"),
        "unordered_constraints": ("unordered_constraints_path", "parquet"),
        "negation_constraints": ("negation_constraints_path", "parquet"),
    }

    def __init__(self):
        """Initialize the S3Manager with a spark manager instance and configuration."""
        
        self.spark = SparkManager.get_spark_session()
        self.config = get_system_config()
        
        # Initialize boto3 S3 client
        try:
            self.s3_client = self._create_s3_client()
        except Exception as e:
            logger.error(f"Error initializing S3 client: {e}")
            raise
        
        # Initialize Spark based on system configuration
        self.initialize_spark()
    
    def initialize_spark(self) -> None:
        """
        Initialize the Spark session configuration for S3 access.
        Assumes spark manager has already been started.

        """

        if self.spark is None:
            raise RuntimeError("Spark session not available. Ensure spark manager is started before initializing S3Manager.")
        
        if self.config.get("s3_access_key") and self.config.get("s3_secret_key"):
            self.spark.conf.set("spark.hadoop.fs.s3a.access.key", self.config["s3_access_key"])
            self.spark.conf.set("spark.hadoop.fs.s3a.secret.key", self.config["s3_secret_key"])
        
        if self.config.get("s3_endpoint"):
            self.spark.conf.set("spark.hadoop.fs.s3a.endpoint", self.config["s3_endpoint"])
 
        logger.info("Spark session configured for S3 access.")
    
    def initialize_db(self, preprocess_config: Dict[str, Any] = {}) -> None:
        """
        Create the appropriate bucket in S3.
        
        This method can optionally clear previous data based on configuration.

        """

        metadata = MetaData(
            storage_namespace=preprocess_config.get("storage_namespace", "siesta"),
            log_name=preprocess_config.get("log_name", "default_log"),
            storage_type="s3"
        )

        self.ensure_namespace(metadata.storage_namespace)

        # If clear_existing is True, delete all objects of the specified log
        if preprocess_config.get("clear_existing", False) and not self.delete_log(metadata):
            raise RuntimeError(f"Could not delete the existing log '{metadata.log_name}'.")

        # Check if sequence table already exists before creating
        try:
            self.spark.read.format("delta").load(metadata.sequence_table_path)
            logger.info(f"Sequence table already exists at {metadata.sequence_table_path}")
        except Exception as e:
            if not _is_missing_table(e):
                raise  # creating it now would wipe an existing table
            logger.info(f"Sequence table does not exist, will create new one")

            empty_seq_df = self.spark.createDataFrame([], schema=Event.get_schema())

            empty_seq_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(metadata.sequence_table_path)
        
        # Check if the trace metadata table exists before creating
        try:
            self.spark.read.format("delta").load(metadata.trace_metadata_table_path)
            logger.info(f"Trace Metadata table already exists at {metadata.trace_metadata_table_path}")
        except Exception as e:
            if not _is_missing_table(e):
                raise  # creating it now would wipe an existing table
            logger.info(f"Trace Metadata table does not exist, will create new one")

            empty_trace_mtd_df = self.spark.createDataFrame([], schema=Trace_metadata_table_schema)
            empty_trace_mtd_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(metadata.trace_metadata_table_path)

        
        # Check if Last Checked table already exists before creating
        try:
            self.spark.read.format("delta").load(metadata.last_checked_table_path)
            logger.info(f"Last Checked table already exists at {metadata.last_checked_table_path}")
        except Exception as e:
            if not _is_missing_table(e):
                raise  # creating it now would wipe an existing table
            logger.info(f"Last Checked table does not exist, will create new one")

            empty_last_checked_df = self.spark.createDataFrame([], schema=Last_Checked_table_schema)
            empty_last_checked_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(metadata.last_checked_table_path)
        

        # Check if Pairs index table already exists before creating
        try:
            self.spark.read.format("delta").load(metadata.pairs_index_path)
            logger.info(f"Pairs Index table already exists at {metadata.pairs_index_path}")
        except Exception as e:
            if not _is_missing_table(e):
                raise  # creating it now would wipe an existing table
            logger.info(f"Pairs Index table does not exist, will create new one")

            empty_index_pairs = self.spark.createDataFrame([], schema=EventPair.get_schema())
            empty_index_pairs.write \
                .format("delta") \
                .partitionBy("source") \
                .mode("overwrite") \
                .save(metadata.pairs_index_path)
        

        # Check if Count table already exists before creating
        try:
            self.spark.read.format("delta").load(metadata.count_table_path)
            logger.info(f"Count table already exists at {metadata.count_table_path}")
        except Exception as e:
            if not _is_missing_table(e):
                raise  # creating it now would wipe an existing table
            logger.info(f"Count table does not exist, will create new one")

            empty_count_df = self.spark.createDataFrame([], schema=count_table_schema)
            empty_count_df.write \
                .format("delta") \
                .mode("overwrite") \
                .partitionBy("source") \
                .partitionBy("target") \
                .save(metadata.count_table_path)

        logger.info(f"Database structure initialized at {metadata.count_table_path}")

    def ensure_namespace(self, storage_namespace: str) -> None:
        try:
            self.s3_client.head_bucket(Bucket=storage_namespace)
            logger.info(f"Using existing bucket '{storage_namespace}'")
        except ClientError as e:
            if e.response['Error']['Code'] != '404':
                logger.error(f"Error checking bucket: {e}")
                raise
            # Bucket doesn't exist, create it
            try:
                self.s3_client.create_bucket(Bucket=storage_namespace)
                logger.info(f"Created bucket '{storage_namespace}'")
            except ClientError as create_error:
                logger.error(f"Error creating bucket: {create_error}")
                raise

    def _create_s3_client(self):
        """Create and configure boto3 S3 client.
        
        Args:
            config: Configuration dictionary containing S3 credentials and endpoint
            
        Returns:
            boto3 S3 client
        """
        s3_config = {}
        
        if self.config.get("s3_access_key") and self.config.get("s3_secret_key"):
            s3_config['aws_access_key_id'] = self.config["s3_access_key"]
            s3_config['aws_secret_access_key'] = self.config["s3_secret_key"]
        
        if self.config.get("s3_endpoint"):
            s3_config['endpoint_url'] = self.config["s3_endpoint"]
        
        return boto3.client('s3', **s3_config)


    def _resolve_kafka_servers(self) -> str:
        # Resolve Kafka address based on Spark deployment mode
        kafka_servers = self.config.get("kafka_bootstrap_servers", "localhost:9092")
        # If using remote Spark cluster (Docker), use Docker bridge IP for Kafka
        # This IP is accessible from BOTH the host (driver) and Docker containers (executors)
        if SparkManager.get_spark_mode(self.config) == "standalone":
            if "localhost" in kafka_servers or "127.0.0.1" in kafka_servers:
                try:
                    bridge_ip = SparkManager.get_docker_bridge_ip()
                    kafka_servers = kafka_servers.replace("localhost", bridge_ip).replace("127.0.0.1", bridge_ip)
                    logger.info(f"Using Docker bridge IP for Kafka: {kafka_servers}")
                except Exception as e:
                    logger.info(f"Warning - could not get bridge IP: {e}")
        else:
            # Local mode - localhost works fine
            logger.info(f"Using local Kafka address: {kafka_servers}")
        return kafka_servers

    def _ensure_kafka_topic(self, kafka_servers: str, topic: str) -> None:
        """
        Check that the brokers answer and create the topic if it does not exist.

        Spark connects in the background: without this check, an unreachable broker or a
        missing topic leaves a stream that looks started but never receives an event.
        """
        jvm = self.spark._jvm
        props = jvm.java.util.Properties()
        props.setProperty("bootstrap.servers", kafka_servers)
        props.setProperty("request.timeout.ms", "10000")
        props.setProperty("default.api.timeout.ms", "20000")
        admin = None
        try:
            admin = jvm.org.apache.kafka.clients.admin.AdminClient.create(props)
            if not admin.listTopics().names().get().contains(topic):
                empty = jvm.java.util.Optional.empty
                new_topic = jvm.org.apache.kafka.clients.admin.NewTopic(topic, empty(), empty())
                admin.createTopics([new_topic]).all().get()
                logger.info(f"Created Kafka topic '{topic}'.")
        except Py4JJavaError as e:
            if "TopicExistsException" in str(e.java_exception):
                return  # created by someone else in the meantime
            raise ConnectionError(
                f"Cannot use topic '{topic}' on Kafka at {kafka_servers}: {e.java_exception}. "
                "Check kafka_bootstrap_servers and that the address the broker advertises is reachable from here."
            ) from e
        finally:
            if admin is not None:
                admin.close()


    def initialize_streaming_collector(self, preprocess_config: Dict[str, Any] = {}) -> StreamingQuery | None:
        """
        Set up streaming from Kafka to S3 if enabled in configuration.
        
        Args:
            preprocess_config: Configuration dictionary containing event settings
        """
        # Begin listening to kafka
        logger.info("Setting up streaming from Kafka for log " + preprocess_config.get("log_name", "default_log") + "...")
        from pyspark.sql.functions import col, from_json
        
        # Define schema for incoming JSON events using source field names
        schema = EventConfig.from_preprocess_config(preprocess_config, "json").get_source_schema()
        
        kafka_servers = self._resolve_kafka_servers()
        topic = preprocess_config.get("kafka_topic", "default_log")
        self._ensure_kafka_topic(kafka_servers, topic)

        namespace = preprocess_config.get("storage_namespace", "siesta")
        log_name = preprocess_config.get("log_name", "default_log")

        # Read streaming data from Kafka
        raw_events_streaming_df = (self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", kafka_servers)
            .option("subscribe", topic)
            # Only for the first run of a log; later runs resume from the checkpoint
            .option("startingOffsets", preprocess_config.get("kafka_starting_offsets", "earliest"))
            .option("failOnDataLoss", "false")
            .load())

        # Parse JSON from Kafka value field and write as JSON Lines
        parsed_events_df = raw_events_streaming_df.select(
            from_json(col("value").cast("string"), schema).alias("data")
        ).select("data.*")
        
        # Store parsed events as JSON lines by 1-min triggering to bundle rows into file
        streaming_query = (parsed_events_df
            .writeStream
            .queryName(f"collect_raw_events:{namespace}/{log_name}")
            .format("json")
            .option("path", self.get_steaming_collector_path(preprocess_config))
            .option("checkpointLocation", f"s3a://{namespace}/{log_name}/{self.config.get('checkpoint_dir', 'checkpoints')}/")
            .outputMode("append")
            .trigger(processingTime='10 seconds')
            .start())

        logger.info(f"Started streaming query from Kafka topic '{topic}' to S3.")
        return streaming_query
    
    def get_steaming_collector_path(self, preprocess_config: Dict[str, Any]) -> str:
        """
        Get the S3 path where the streaming collector stores data.
        
        Args:
            preprocess_config: Configuration dictionary containing event settings
            
        Returns:
            Path as a string
        """
        return f"s3a://{preprocess_config.get('storage_namespace', 'siesta')}/{preprocess_config.get('log_name', 'default_log')}/{preprocess_config.get('raw_events_dir', 'raw_events')}/"
    
    def get_checkpoint_location(self, metadata: MetaData, checkpoint_table: str = "example_table") -> str:
        """
        Get the S3 path for streaming checkpoint location.
        
        Args:
            log_name: Name of the log
            checkpoint_table: Name of the checkpoint table (e.g., 'index', 'collector')
            
        Returns:
            Path as a string
        """
        namespace = metadata.storage_namespace
        log_name = metadata.log_name
        return f"s3a://{namespace}/{log_name}/{self.config.get('checkpoint_dir', 'checkpoints')}/{checkpoint_table}/"


    def upload_file(self, preprocess_config: Dict[str, Any], local_path: str, destination_path: str) -> str:
        """
        Upload a local file to S3.
        
        Args:
            preprocess_config: Configuration dictionary passed during execution
            local_path: Path to the local file
            destination_path: Path/Name for the file in storage (key)
            
        Returns:
            The S3A URI to access the uploaded file
        """
        
        key = destination_path
        if "/" in key:
            key = key.split("/")[-1]
        key = f"{preprocess_config.get('log_name', 'default_log')}/batches/{key}"
            
        logger.info(f"Uploading '{local_path}' to bucket '{preprocess_config.get('storage_namespace', 'siesta')}' with key '{key}'...")
        try:
            self.s3_client.upload_file(local_path, preprocess_config.get('storage_namespace', 'siesta'), key)
            logger.info("Upload successful.")
            
            # Construct S3A URI for Spark
            return f"s3a://{preprocess_config.get('storage_namespace', 'siesta')}/{key}"
        except Exception as e:
            logger.info(f"Upload failed: {e}")
            raise
    
    def upload_file_object(self, preprocess_config: Dict[str, Any], file_obj: UploadFile, destination_path: str) -> str:
        """
        Upload an in-memory file (UploadFile) to S3.
        
        Args:
            preprocess_config: Configuration dictionary passed during execution
            file_obj: UploadFile object containing the file data
            destination_path: Path/Name for the file in storage (key)
        Returns:
            The S3A URI to access the uploaded file
        """
        
        key = destination_path
        if "/" in key:
            key = key.split("/")[-1]
        key = f"{preprocess_config.get('log_name', 'default_log')}/batches/{key}"

        logger.info(f"Uploading in-memory file to bucket '{preprocess_config.get('storage_namespace', 'siesta')}' with key '{key}'...")
        try:
            self.s3_client.upload_fileobj(file_obj.file, preprocess_config.get('storage_namespace', 'siesta'), key)
            logger.info("Upload successful.")
            
            # Construct S3A URI for Spark
            return f"s3a://{preprocess_config.get('storage_namespace', 'siesta')}/{key}"
        except Exception as e:
            logger.info(f"Upload failed: {e}")
            raise
    
    # The files of a log are kept under batches/. One that still has to be indexed also has an
    # empty object of the same name under pending_batches/.

    def _pending_key(self, metadata: MetaData, batch: str) -> str:
        return f"{metadata.log_name}/pending_batches/{batch}"

    def add_pending_batch(self, metadata: MetaData, batch: str) -> None:
        self.s3_client.put_object(Bucket=metadata.storage_namespace, Key=self._pending_key(metadata, batch), Body=b"")

    def list_pending_batches(self, metadata: MetaData) -> list[Dict[str, Any]]:
        prefix = self._pending_key(metadata, "")
        pages = self.s3_client.get_paginator("list_objects_v2").paginate(Bucket=metadata.storage_namespace, Prefix=prefix)
        try:
            objects = [obj for page in pages for obj in page.get("Contents", [])]
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchBucket":
                return []
            raise
        return [
            {
                "batch": (batch := obj["Key"].removeprefix(prefix)),
                "path": f"s3a://{metadata.storage_namespace}/{metadata.log_name}/batches/{batch}",
                "uploaded_at": obj["LastModified"].isoformat(),
            }
            for obj in sorted(objects, key=lambda obj: obj["Key"])
        ]

    def remove_pending_batch(self, metadata: MetaData, batch: str, delete_file: bool = False) -> None:
        self.s3_client.delete_object(Bucket=metadata.storage_namespace, Key=self._pending_key(metadata, batch))
        if delete_file:
            self.s3_client.delete_object(Bucket=metadata.storage_namespace, Key=f"{metadata.log_name}/batches/{batch}")

    def close_spark(self) -> None:
        """Close the Spark connection using sparkManager."""
        SparkManager.shutdown()
        self.spark = None
        # Note: boto3 clients don't need explicit closing
        logger.info("Spark session closed.")
    
    
    def read_activity_index(self, metadata: MetaData) -> DataFrame:
        """
        Load the Activity index from S3 (stored in Activity index table).
        
        Args:
            metadata: MetaData object containing the metadata
            
        Returns:
            DataFrame containing Event objects
        """
        try:
            # Not as plain parquet: that would also read files that Delta has replaced or rolled back
            df = self.spark.read.format("delta").load(metadata.activity_index_path) # type: ignore
            logger.info(f"Read {df.count()} records from the Activity index table")
            return df
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Error reading Activity Index: {e}")
            return self.spark.createDataFrame([], schema=Event.get_schema()) # type: ignore

    
    ###########################################
    ########### Pairs index Methods ###########
    ###########################################

    def read_pairs_index(self, metadata: Any) -> DataFrame:
        """
        Read the S3 Index table
        """ 
        try:
            df = self.spark.read.format("delta").load(metadata.pairs_index_path)
            return df
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Error reading from {metadata.pairs_index_path}: {e}")
            return self.spark.createDataFrame([], schema=EventPair.get_schema())


    def write_pairs_index(self, new_pairs: DataFrame, metadata: MetaData) -> None:
        """
        Write the combined pairs to S3 IndexTable, grouped by interval and first event.
        
        Args:
            new_pairs: RDD containing newly generated pairs
            metadata: MetaData object containing the metadata
        """
        try:
            new_pairs.write.partitionBy("source").format("delta").mode("append").save(metadata.pairs_index_path)
            logger.info(f"Wrote new pairs to {metadata.pairs_index_path}")
        except Exception as e:
            logger.error(f"Error writing IndexTable: {e}")
            raise
    
    ###########################################
    ######## All-or-nothing index steps #######
    ###########################################

    # Each step keeps a small JSON journal next to the log's tables:
    #   {"batch_id": ..., "done": false, "tables": {"pairs_index": 12, ...}}
    # with the Delta version of each table before the step. While "done" is false, restoring
    # these versions undoes whatever part of the step was written.

    def _journal_key(self, metadata: MetaData, step: str) -> str:
        return f"{metadata.log_name}/indexing_journal/{step}.json"

    def _read_journal(self, metadata: MetaData, step: str) -> Dict[str, Any] | None:
        try:
            response = self.s3_client.get_object(
                Bucket=metadata.storage_namespace, Key=self._journal_key(metadata, step)
            )
            return json.loads(response["Body"].read())
        except ClientError as e:
            if e.response["Error"]["Code"] in ("NoSuchKey", "NoSuchBucket", "404"):
                return None
            raise

    def _write_journal(self, metadata: MetaData, step: str, batch_id: Any, done: bool, tables: Dict[str, int | None]) -> None:
        self.s3_client.put_object(
            Bucket=metadata.storage_namespace,
            Key=self._journal_key(metadata, step),
            Body=json.dumps({"batch_id": batch_id, "done": done, "tables": tables}).encode(),
        )

    def _table_version(self, metadata: MetaData, table: str) -> int | None:
        """Current Delta version of a table, None if it does not exist yet."""
        path = getattr(metadata, self._ADMIN_TABLES[table][0])
        if not DeltaTable.isDeltaTable(self.spark, path):
            return None
        return DeltaTable.forPath(self.spark, path).history(1).select("version").first()[0]

    def _restore_tables(self, metadata: MetaData, versions: Dict[str, int | None]) -> None:
        for table, version in versions.items():
            current = self._table_version(metadata, table)
            if current == version:
                continue
            delta_table_path = getattr(metadata, self._ADMIN_TABLES[table][0])
            delta_table = DeltaTable.forPath(self.spark, delta_table_path)
            if version is None:
                delta_table.delete()  # created by the unfinished step
            else:
                delta_table.restoreToVersion(version)
            logger.warning(f"Rolled back {table} of log '{metadata.log_name}' after an unfinished indexing step.")
            # Spark may still have the contents from before the rollback cached
            self.spark.catalog.refreshByPath(delta_table_path)

    def begin_indexing_step(self, metadata: MetaData, step: str, batch_id: Any, tables: list[str]) -> bool:
        journal = self._read_journal(metadata, step)
        if journal and journal["done"] and journal["batch_id"] == batch_id:
            return False
        if journal and not journal["done"]:
            self._restore_tables(metadata, journal["tables"])
        versions = {table: self._table_version(metadata, table) for table in tables}
        self._write_journal(metadata, step, batch_id, done=False, tables=versions)
        return True

    def end_indexing_step(self, metadata: MetaData, step: str, batch_id: Any) -> None:
        self._write_journal(metadata, step, batch_id, done=True, tables={})

    def rollback_indexing_step(self, metadata: MetaData, step: str) -> None:
        journal = self._read_journal(metadata, step)
        if journal and not journal["done"]:
            self._restore_tables(metadata, journal["tables"])
            self._write_journal(metadata, step, batch_id=None, done=True, tables={})

    def get_indexing_step_state(self, metadata: MetaData, step: str, batch_id: Any = None) -> str | None:
        journal = self._read_journal(metadata, step)
        if journal is None or batch_id not in (None, journal["batch_id"]):
            return None
        return "done" if journal["done"] else "unfinished"

    ###########################################
    ########## MetaData Table Methods #########
    ###########################################

    def read_metadata_table(self, metadata: MetaData) -> MetaData:
        """
        Construct metadata by loading existing metadata from S3 or creating new.
        
        Args:
            preprocess_config: Configuration dictionary containing storage settings
            
        Returns:
            MetaData object containing the current stored metadata
        """

        log_name = metadata.log_name

        # Initialize MetaData object with defaults
        metadata.trace_count = 0
        metadata.event_count = 0
        metadata.pair_count = 0
        metadata.first_timestamp = None
        metadata.last_timestamp = None
        metadata.last_mined_timestamp = None
        try:
            # Try to read the Delta table directly - if it doesn't exist, an exception will be raised
            metadata_df = self.spark.read.format("delta").load(metadata.metadata_table_path)
            
            row = metadata_df.head(1)
            if row:
                r = row[0]
                metadata.trace_count = r.trace_count or 0
                metadata.event_count = r.event_count or 0
                metadata.pair_count = r.pair_count or 0
                metadata.first_timestamp = r.first_timestamp
                metadata.last_timestamp = r.last_timestamp
                metadata.last_mined_timestamp = r.last_mined_timestamp
                metadata.storage_type = "s3"
                logger.info(f"Loaded existing metadata for {log_name}")
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Metadata does not exist for {log_name}. Initialized defaults.")
        return metadata
    
    def write_metadata_table(self, metadata: MetaData) -> None:
        """
        Persist metadata to S3 in Delta format.
        
        Args:
            metadata: MetaData object containing the metadata
        """
        # Convert MetaData object to dictionary
        metadata_dict = metadata.to_dict()

        # Create DataFrame and store 
        metadata_df = self.spark.createDataFrame([metadata_dict], schema=MetaData.get_schema())

        metadata_df.write \
            .format("delta") \
            .mode("overwrite") \
            .option("mergeSchema", "true") \
            .save(metadata.metadata_table_path)
        
        logger.info(f"Metadata written to {metadata.metadata_table_path}")



    ###########################################
    ########## Sequence Table Methods #########
    ###########################################

    def write_sequence_table(self, events_df: DataFrame, metadata: MetaData) -> None:
        """
        Write the Sequence Table to S3 in Delta format.

        Args:
            events_df: DataFrame containing processed events
            metadata: MetaData object containing the metadata
        """        
        try:
            delta_table = DeltaTable.forPath(self.spark, metadata.sequence_table_path)
            delta_table.alias("existing").merge(
                events_df.alias("new"),
                "existing.trace_id = new.trace_id "
                "AND existing.activity = new.activity "
                "AND existing.position = new.position"
            ).whenNotMatchedInsertAll() \
             .execute()

            logger.info(f"S3 Manager wrote to sequence table")
        except Exception as e:
            logger.info(f"Error writing on {metadata.sequence_table_path}: {e}")
            raise


    def read_sequence_table(self, metadata: MetaData, filter_out: Any | None = None) -> DataFrame:
        """
        Read data as a DataFrame from the SequenceTable stored in S3.
        
        Args:
            metadata: MetaData object containing the metadata
        Returns:
            DataFrame containing Event objects
        """
        try:
            df = self.spark.read.format("delta").load(metadata.sequence_table_path)
            logger.info(f"Read {df.count()} records from {metadata.sequence_table_path}.")
            if filter_out == "mined" and metadata.last_mined_timestamp:
                df = df.select("*").where(col("start_timestamp") > lit(metadata.last_mined_timestamp))
            return df
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Error reading from {metadata.sequence_table_path}: {e}")
            return self.spark.createDataFrame([], schema=Event.get_schema())

    
    ####################################################
    ############## Trace Metadata Methods ##############
    ####################################################

    def read_trace_metadata_table(self, metadata: Any) -> DataFrame:
        """
        Read the trace metadata table
        """
        try:
            df = self.spark.read.format("delta").load(metadata.trace_metadata_table_path)
            return df
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Error reading from {metadata.trace_metadata_table_path}: {e}")
            return self.spark.createDataFrame([], schema=Trace_metadata_table_schema)
    
    def write_trace_metadata_table(self, trace_metadata_df: DataFrame, metadata: Any) -> None:
        """
        Write the Trace metadata table to the DB
        """
        try:
            trace_metadata_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(metadata.trace_metadata_table_path)  
        except Exception as e:
            logger.info(f"Error writing on {metadata.trace_metadata_table_path}: {e}")
            raise


    ###########################################
    ######### Activity index Methods ##########
    ###########################################
    def write_activity_index(self, events_df: DataFrame, metadata: MetaData, batch_id: int | None = None) -> None:
        """
        Write processed events to S3 Activity index in Delta format.
        
        Args:
            events_df: DataFrame containing processed events
            metadata: MetaData object containing the metadata
            batch_id: Streaming batch the events belong to; a batch that was already written is skipped
        """        
        try:
            writer = events_df.write \
                .format("delta") \
                .partitionBy("activity") \
                .mode("append") \
                .option("mergeSchema", "true")
            if batch_id is not None:
                # Delta ignores a write whose version is not newer than the last one of the same application
                writer = writer.option("txnAppId", "siesta_activity_index").option("txnVersion", batch_id)
            writer.save(metadata.activity_index_path)
            
        except Exception as e:
            logger.info(f"Error writing on {metadata.activity_index_path}: {e}")
            raise

    #################################################
    ########## Last Checked Table Methods ###########
    #################################################
    def write_last_checked_table(self, last_checked: DataFrame, metadata: MetaData) -> None:
        """
        Store new records for last checked timestamps to S3.
        
        Args:
            last_checked: DataFrame containing timestamp of last completion for each event type pair per trace
            metadata: MetaData object containing the metadata
        """
        try:
            # Merge instead of overwriting: the batch only covers the traces it touched, and
            # without its entry a pair would be extracted again the next time its trace grows.
            DeltaTable.forPath(self.spark, metadata.last_checked_table_path).alias("existing").merge(
                last_checked.alias("new"),
                "existing.trace_id = new.trace_id "
                "AND existing.source = new.source "
                "AND existing.target = new.target"
            ).withSchemaEvolution() \
             .whenMatchedUpdateAll() \
             .whenNotMatchedInsertAll() \
             .execute()
            logger.info(f"Wrote last checked data to {metadata.last_checked_table_path}")
        except Exception as e:
            logger.error(f"Error writing LastCheckedTable: {e}")
            raise
    
        
    def read_last_checked_table(self, metadata: MetaData) -> DataFrame:
        """
        Load data from the LastCheckedTable in S3.
        
        Args:
            metadata: MetaData object containing the metadata
            
        Returns:
            DataFrame with last timestamps per event type pair per trace
        """
        try:
            df = self.spark.read.format("delta").load(metadata.last_checked_table_path)
            if "last_checked_position" not in df.columns:  # table from before this column existed
                df = df.withColumn("last_checked_position", lit(None).cast("int"))
            return df
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Error reading LastCheckedTable: {e}")
            return self.spark.createDataFrame([], schema=Last_Checked_table_schema) # type: ignore
        
    #################################################
    ############## Count Table Methods ##############
    #################################################

    def read_count_table(self, metadata: MetaData) -> DataFrame:
        try:
            df = self.spark.read.format("delta").load(metadata.count_table_path)
            return df
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Error reading Count table: {e}")
            return self.spark.createDataFrame([], schema=count_table_schema)

    def write_count_table(self, count_df:DataFrame, metadata:MetaData) -> None:
        """
        Add the statistics of newly indexed pairs to the Count table.

        Args:
            count_df: Statistics of the new pairs only, one row per (source, target)
            metadata: MetaData object containing the metadata
        """
        try:
            DeltaTable.forPath(self.spark, metadata.count_table_path).alias("existing").merge(
                count_df.alias("new"),
                "existing.source = new.source AND existing.target = new.target"
            ).whenMatchedUpdate(set={
                "total_duration": "existing.total_duration + new.total_duration",
                "total_completions": "existing.total_completions + new.total_completions",
                "min_duration": "least(existing.min_duration, new.min_duration)",
                "max_duration": "greatest(existing.max_duration, new.max_duration)",
                "sum_squared_duration": "existing.sum_squared_duration + new.sum_squared_duration",
            }).whenNotMatchedInsertAll() \
             .execute()

        except Exception as e:
            logger.error(f"S3Manager: Error writing Count Table: {e}")
            raise

    def list_namespaces(self) -> list[str]:
        """
        List all S3 buckets accessible to the configured client.

        Returns:
            List of bucket names.
        """
        try:
            response = self.s3_client.list_buckets()
            return [b["Name"] for b in response.get("Buckets", [])]
        except ClientError as e:
            logger.error(f"Error listing buckets: {e}")
            return []

    def list_logs(self, storage_namespace: str) -> list[str]:
        """
        List all log names (top-level prefixes) stored under an S3 bucket.

        Args:
            storage_namespace: Name of the bucket to list logs from.

        Returns:
            List of log names.
        """
        try:
            paginator = self.s3_client.get_paginator("list_objects_v2")
            pages = paginator.paginate(Bucket=storage_namespace, Delimiter="/")
            log_names = []
            for page in pages:
                for prefix in page.get("CommonPrefixes", []):
                    log_names.append(prefix["Prefix"].rstrip("/"))
            return log_names
        except ClientError as e:
            logger.error(f"Error listing logs in bucket '{storage_namespace}': {e}")
            return []

    def log_exists(self, task_config: Dict[str, Any]) -> bool:
        """
        Check whether the log has been indexed, by listing objects of its sequence table.

        Args:
            task_config: Configuration dictionary containing 'log_name' and
                         'storage_namespace'.

        Returns:
            True if at least one object is found, False otherwise.
        """
        namespace = task_config.get("storage_namespace", "siesta")
        log_name = task_config.get("log_name", "default_log")
        prefix = f"{log_name}/sequence_table/"
        try:
            response = self.s3_client.list_objects_v2(
                Bucket=namespace,
                Prefix=prefix,
                MaxKeys=1
            )
            exists = response.get("KeyCount", 0) > 0
            if not exists:
                logger.info(f"Log '{log_name}' not found in bucket '{namespace}'.")
            return exists
        except ClientError as e:
            logger.warning(f"Could not verify existence of log '{log_name}' in bucket '{namespace}': {e}")
            return False


    def _delete_prefix(self, bucket: str, prefix: str = "") -> bool:
        """
        Delete every object under a given prefix in a bucket (the whole bucket if prefix is empty).
        """
        try:
            paginator = self.s3_client.get_paginator('list_objects_v2')
            pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
            for page in pages:
                objects = [{'Key': obj['Key']} for obj in page.get('Contents', [])]
                if objects:
                    self.s3_client.delete_objects(Bucket=bucket, Delete={'Objects': objects})
            return True
        except ClientError as e:
            logger.error(f"Error deleting objects under '{bucket}/{prefix}': {e}")
            return False

    def delete_log(self, metadata: MetaData) -> bool:
        """
        Permanently delete all objects stored under a log's prefix in its namespace bucket.
        """
        namespace = metadata.storage_namespace
        prefix = f"{metadata.log_name}/"
        deleted = self._delete_prefix(namespace, prefix)
        # Spark did not see the deletion, and must not answer from what it remembers of the tables
        SparkManager.clear_delta_cache()
        for path_attr, _ in self._ADMIN_TABLES.values():
            try:
                self.spark.catalog.refreshByPath(getattr(metadata, path_attr))
            except Exception as e:
                logger.warning(f"Could not refresh {path_attr} of deleted log '{metadata.log_name}': {e}")
        if deleted:
            logger.info(f"Deleted log '{metadata.log_name}' from bucket '{namespace}'.")
        return deleted

    def delete_namespace(self, storage_namespace: str) -> bool:
        """
        Permanently delete a bucket and all objects stored within it.
        """
        if not self._delete_prefix(storage_namespace):
            return False
        try:
            self.s3_client.delete_bucket(Bucket=storage_namespace)
            logger.info(f"Deleted namespace '{storage_namespace}'.")
            return True
        except ClientError as e:
            logger.error(f"Error deleting bucket '{storage_namespace}': {e}")
            return False

    def list_tables(self, metadata: MetaData) -> list[str]:
        """
        List the canonical table names available for ad-hoc administrative access.
        """
        return list(self._ADMIN_TABLES.keys())

    def read_table(self, metadata: MetaData, table_name: str) -> DataFrame:
        """
        Load an arbitrary named table for ad-hoc administrative access via Spark.
        """
        if table_name not in self._ADMIN_TABLES:
            raise ValueError(
                f"Unknown table '{table_name}'. Available tables: {', '.join(self._ADMIN_TABLES)}"
            )
        path_attr, file_format = self._ADMIN_TABLES[table_name]
        path = getattr(metadata, path_attr)
        try:
            return self.spark.read.format(file_format).load(path)
        except Exception as e:
            logger.info(f"Error reading table '{table_name}' from {path}: {e}")
            return self.spark.createDataFrame([], schema=StructType([]))

    ###########################################
    ##### Declarative Mining Constraints ######
    ###########################################
    @staticmethod
    def _overwrite_parquet(df: DataFrame, path: str) -> None:
        # Spark deletes the old files first, so a write that is cancelled would lose them
        with uncancellable():
            df.write.parquet(path=path, mode="overwrite")

    def read_positional_constraints(self, metadata: MetaData, filter_out_df: DataFrame | None = None) -> DataFrame:
        try:
            c = self.spark.read.parquet(metadata.positional_constraints_path)
            logger.info(f"Read positional constraints from {metadata.positional_constraints_path}.")

            if filter_out_df is not None:
                # Keep only End constraints for unevolved traces
                end_constraints = c.where(col("template") == "end").join(
                    filter_out_df.select("trace_id").distinct(),
                    on="trace_id",
                    how="left_anti"
                )
                # Init constraints are not affected by trace evolution, keep all
                init_constraints = c.where(col("template") == "init")
                c = end_constraints.unionByName(init_constraints)

            return c.select("template", "source", "trace_id")
        except Exception as _:
            logger.info(f"No existing positional constraints found at {metadata.positional_constraints_path}. Returning empty DataFrame.")
            return self.spark.createDataFrame([], schema=ConstraintEntry.get_schema()).select("template", "source", "trace_id")
        
    def write_positional_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        try:
            df = self._complete_schema(df, ConstraintEntry.get_schema())
            self._overwrite_parquet(df, metadata.positional_constraints_path)
            logger.info(f"Wrote positional constraints to {metadata.positional_constraints_path}.")
        except Exception as e:
            logger.error(f"Error writing positional constraints to {metadata.positional_constraints_path}: {e}")
            raise

    def read_existential_constraints(self, metadata: MetaData) -> DataFrame:
        try:
            df = self.spark.read.parquet(metadata.existential_constraints_path)
            logger.info(f"Read existential constraints from {metadata.existential_constraints_path}.")
            return df.select("template", "source", "occurrences", "trace_id")
        except Exception as _:
            logger.info(f"No existing existential constraints found at {metadata.existential_constraints_path}. Returning empty DataFrame.")
            return self.spark.createDataFrame([], schema=ConstraintEntry.get_schema()).select("template", "source", "occurrences", "trace_id")
    
    def write_existential_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        try:
            df = self._complete_schema(df, ConstraintEntry.get_schema())
            self._overwrite_parquet(df, metadata.existential_constraints_path)
            logger.info(f"Wrote existential constraints to {metadata.existential_constraints_path}.")
        except Exception as e:
            logger.error(f"Error writing existential constraints to {metadata.existential_constraints_path}: {e}")
            raise
    
    def read_ordered_constraints(self, metadata: MetaData) -> DataFrame:
        try:
            df = self.spark.read.parquet(metadata.ordered_constraints_path)
            logger.info(f"Read ordered constraints from {metadata.ordered_constraints_path}.")
            return df.select("template", "source", "target", "trace_id")
        except Exception as _:
            logger.info(f"No existing ordered constraints found at {metadata.ordered_constraints_path}. Returning empty DataFrame.")
            return self.spark.createDataFrame([], schema=ConstraintEntry.get_schema()).select("template", "source", "target", "trace_id")
    
    def write_ordered_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        try:
            df = self._complete_schema(df, ConstraintEntry.get_schema())
            self._overwrite_parquet(df, metadata.ordered_constraints_path)
            logger.info(f"Wrote ordered constraints to {metadata.ordered_constraints_path}.")
        except Exception as e:
            logger.error(f"Error writing ordered constraints to {metadata.ordered_constraints_path}: {e}")
            raise

    def read_unordered_constraints(self, metadata: MetaData) -> DataFrame:
        try:
            df = self.spark.read.parquet(metadata.unordered_constraints_path)
            logger.info(f"Read unordered constraints from {metadata.unordered_constraints_path}.")
            return df.select("template", "source", "target", "trace_id")
        except Exception as _:
                logger.info(f"No existing unordered constraints found at {metadata.unordered_constraints_path}. Returning empty DataFrame.")
                return self.spark.createDataFrame([], schema=ConstraintEntry.get_schema()).select("template", "source", "target", "trace_id")
        
    def write_unordered_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        try:
            df = self._complete_schema(df, ConstraintEntry.get_schema())
            self._overwrite_parquet(df, metadata.unordered_constraints_path)
            logger.info(f"Wrote unordered constraints to {metadata.unordered_constraints_path}.")
        except Exception as e:
            logger.error(f"Error writing unordered constraints to {metadata.unordered_constraints_path}: {e}")
            raise        

    def read_negation_constraints(self, metadata: MetaData) -> DataFrame:
        try:
            df = self.spark.read.parquet(metadata.negation_constraints_path)
            logger.info(f"Read negation constraints from {metadata.negation_constraints_path}.")
            return df.select("template", "source", "target", "trace_id")
        except Exception as _:
            logger.info(f"No existing negation constraints found at {metadata.negation_constraints_path}. Returning empty DataFrame.")
            return self.spark.createDataFrame([], schema=ConstraintEntry.get_schema()).select("template", "source", "target", "trace_id")

    def write_negation_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        try:
            df = self._complete_schema(df, ConstraintEntry.get_schema())
            self._overwrite_parquet(df, metadata.negation_constraints_path)
            logger.info(f"Wrote negation constraints to {metadata.negation_constraints_path}.")
        except Exception as e:
            logger.error(f"Error writing negation constraints to {metadata.negation_constraints_path}: {e}")
            raise

    def read_all_activity_pairs(self, metadata: MetaData) -> DataFrame:
        from pyspark.sql.types import StructType, StructField, StringType
        schema = StructType([StructField("source", StringType()), StructField("target", StringType())])
        try:
            df = self.spark.read.format("delta").load(metadata.all_activity_pairs_path)
            logger.info(f"Read all_activity_pairs from {metadata.all_activity_pairs_path}.")
            return df
        except Exception as _:
            logger.info(f"No existing all_activity_pairs table found. Returning empty DataFrame.")
            return self.spark.createDataFrame([], schema=schema)

    def write_all_activity_pairs(self, metadata: MetaData, df: DataFrame) -> None:
        try:
            df.write.format("delta").mode("overwrite").save(metadata.all_activity_pairs_path)
            logger.info(f"Wrote all_activity_pairs to {metadata.all_activity_pairs_path}.")
        except Exception as e:
            logger.error(f"Error writing all_activity_pairs to {metadata.all_activity_pairs_path}: {e}")
            raise
