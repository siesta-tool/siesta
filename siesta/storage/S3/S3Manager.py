"""S3 implementation of the ``StorageManager`` interface.

The tables of each log are stored as Delta tables, and the mined Declare constraints as
Parquet files, under ``s3a://<storage_namespace>/<log_name>/``. Object-level operations
(buckets, uploads, pending-batch markers and indexing journals) use a boto3 client.
"""
import json
from typing import Any, Dict
import boto3
from botocore.exceptions import ClientError
from fastapi import UploadFile
from pyspark.sql.functions import col, lit
from pyspark.sql.types import StructType
from siesta.model.StorageModel import MetaData, hash_str, ConstraintEntry
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.streaming.query import StreamingQuery
from siesta.core.interfaces import StorageManager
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
    """Return whether a read failed because the table or its bucket does not exist."""
    if isinstance(error, AnalysisException):
        return error.getCondition() in ("PATH_NOT_FOUND", "DELTA_TABLE_NOT_FOUND")
    return isinstance(error, Py4JJavaError) and "UnknownStoreException" in str(error.java_exception)


class S3Manager(StorageManager):
    
    """Storage manager backed by S3 (or an S3-compatible service such as MinIO).

    Tables are read and written through Spark. The sequence table, activity index, pairs
    index, count table, metadata table, last-checked table, trace metadata table and the
    table of all activity pairs are Delta tables; the mined constraints are Parquet files.
    Each storage namespace corresponds to a bucket, and each log to a top-level prefix in it.
    """
    
    name = "S3 Storage Manager"
    version = "1.0.0"
    type = "s3"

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
        """Create the S3 client.

        Raises:
            RuntimeError: If the Spark session has not been started.
        """
        try:
            self.s3_client = self._create_s3_client()
        except Exception as e:
            logger.error(f"Error initializing S3 client: {e}")
            raise
        self.initialize_spark()

    @property
    def spark(self) -> SparkSession:
        """The current Spark session.

        Resolved on every access, because the system manager recreates the session when the
        Spark configuration changes.
        """
        return SparkManager.get_spark_session()

    @property
    def config(self):
        """The current system configuration (read-only)."""
        return get_system_config()

    def initialize_spark(self) -> None:
        """Ensure that a Spark session configured for S3 access exists.

        The s3a settings (``spark.hadoop.fs.s3a.*``) are applied from the system configuration
        by ``SparkManager`` when it creates the session.
        """
        SparkManager.get_spark_session()

    def initialize_db(self, preprocess_config: Dict[str, Any] = {}) -> None:
        """Create the bucket of the log and any of its Delta tables that do not exist.

        Creates empty sequence, trace metadata, last-checked, pairs index and count tables.
        Existing tables are left unchanged.

        Args:
            preprocess_config: Configuration of the run. Uses ``storage_namespace``,
                ``log_name`` and ``clear_existing``; if the latter is true, all data of the
                log is deleted first.

        Raises:
            RuntimeError: If ``clear_existing`` is set and the existing log cannot be deleted.
        """

        metadata = MetaData(
            storage_namespace=preprocess_config.get("storage_namespace", "siesta"),
            log_name=preprocess_config.get("log_name", "default_log"),
            storage_type="s3"
        )

        self.ensure_namespace(metadata.storage_namespace)

        if preprocess_config.get("clear_existing", False) and not self.delete_log(metadata):
            raise RuntimeError(f"Could not delete the existing log '{metadata.log_name}'.")

        # Create the sequence table only if it does not exist.
        try:
            self.spark.read.format("delta").load(metadata.sequence_table_path)
            logger.info(f"Sequence table already exists at {metadata.sequence_table_path}")
        except Exception as e:
            if not _is_missing_table(e):
                raise  # Creating the table now could overwrite an existing one.
            logger.info(f"Sequence table does not exist, will create new one")

            empty_seq_df = self.spark.createDataFrame([], schema=Event.get_schema())

            empty_seq_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(metadata.sequence_table_path)
        
        # Create the trace metadata table only if it does not exist.
        try:
            self.spark.read.format("delta").load(metadata.trace_metadata_table_path)
            logger.info(f"Trace Metadata table already exists at {metadata.trace_metadata_table_path}")
        except Exception as e:
            if not _is_missing_table(e):
                raise  # Creating the table now could overwrite an existing one.
            logger.info(f"Trace Metadata table does not exist, will create new one")

            empty_trace_mtd_df = self.spark.createDataFrame([], schema=Trace_metadata_table_schema)
            empty_trace_mtd_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(metadata.trace_metadata_table_path)

        
        # Create the last-checked table only if it does not exist.
        try:
            self.spark.read.format("delta").load(metadata.last_checked_table_path)
            logger.info(f"Last Checked table already exists at {metadata.last_checked_table_path}")
        except Exception as e:
            if not _is_missing_table(e):
                raise  # Creating the table now could overwrite an existing one.
            logger.info(f"Last Checked table does not exist, will create new one")

            empty_last_checked_df = self.spark.createDataFrame([], schema=Last_Checked_table_schema)
            empty_last_checked_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(metadata.last_checked_table_path)
        

        # Create the pairs index only if it does not exist.
        try:
            self.spark.read.format("delta").load(metadata.pairs_index_path)
            logger.info(f"Pairs Index table already exists at {metadata.pairs_index_path}")
        except Exception as e:
            if not _is_missing_table(e):
                raise  # Creating the table now could overwrite an existing one.
            logger.info(f"Pairs Index table does not exist, will create new one")

            empty_index_pairs = self.spark.createDataFrame([], schema=EventPair.get_schema())
            empty_index_pairs.write \
                .format("delta") \
                .partitionBy("source") \
                .mode("overwrite") \
                .save(metadata.pairs_index_path)
        

        # Create the count table only if it does not exist.
        try:
            self.spark.read.format("delta").load(metadata.count_table_path)
            logger.info(f"Count table already exists at {metadata.count_table_path}")
        except Exception as e:
            if not _is_missing_table(e):
                raise  # Creating the table now could overwrite an existing one.
            logger.info(f"Count table does not exist, will create new one")

            empty_count_df = self.spark.createDataFrame([], schema=count_table_schema)
            empty_count_df.write \
                .format("delta") \
                .mode("overwrite") \
                .partitionBy("source") \
                .save(metadata.count_table_path)

        logger.info(f"Database structure initialized at {metadata.count_table_path}")

    def ensure_namespace(self, storage_namespace: str) -> None:
        """Create the bucket ``storage_namespace`` if it does not exist.

        The bucket is created in the configured ``s3_region``, if any.

        Raises:
            ClientError: If the bucket cannot be inspected or created.
        """
        try:
            self.s3_client.head_bucket(Bucket=storage_namespace)
            logger.info(f"Using existing bucket '{storage_namespace}'")
        except ClientError as e:
            if e.response['Error']['Code'] != '404':
                logger.error(f"Error checking bucket: {e}")
                raise
            try:
                region = self.config.get("s3_region")
                if region and region != "us-east-1":  # S3 rejects an explicit LocationConstraint for us-east-1.
                    self.s3_client.create_bucket(Bucket=storage_namespace,
                                                 CreateBucketConfiguration={"LocationConstraint": region})
                else:
                    self.s3_client.create_bucket(Bucket=storage_namespace)
                logger.info(f"Created bucket '{storage_namespace}'")
            except ClientError as create_error:
                logger.error(f"Error creating bucket: {create_error}")
                raise

    def _create_s3_client(self):
        """Return a boto3 S3 client configured from the system configuration.

        The credentials, endpoint and region are passed to the client only if they are set
        in the configuration (``s3_access_key``/``s3_secret_key``, ``s3_endpoint``,
        ``s3_region``); otherwise the boto3 defaults apply.
        """
        s3_config = {}
        
        if self.config.get("s3_access_key") and self.config.get("s3_secret_key"):
            s3_config['aws_access_key_id'] = self.config["s3_access_key"]
            s3_config['aws_secret_access_key'] = self.config["s3_secret_key"]
        
        if self.config.get("s3_endpoint"):
            s3_config['endpoint_url'] = self.config["s3_endpoint"]

        if self.config.get("s3_region"):
            s3_config['region_name'] = self.config["s3_region"]

        return boto3.client('s3', **s3_config)


    def _resolve_kafka_servers(self) -> str:
        """Return the Kafka bootstrap servers as reachable from the executors.

        In standalone mode, loopback addresses are replaced with the Docker bridge address (see
        ``SparkManager.executor_address``).
        """
        kafka_servers = SparkManager.executor_address(self.config["kafka_bootstrap_servers"], self.config)
        logger.info(f"Using Kafka address: {kafka_servers}")
        return kafka_servers

    def _ensure_kafka_topic(self, kafka_servers: str, topic: str) -> None:
        """Verify that the Kafka brokers are reachable and create the topic if it does not exist.

        Spark connects to Kafka asynchronously, so without this check an unreachable broker or
        a missing topic would yield a streaming query that appears to be running but never
        receives events.

        Args:
            kafka_servers: Bootstrap servers, as reachable from the driver.
            topic: Name of the topic.

        Raises:
            ConnectionError: If the brokers cannot be reached or the topic cannot be created.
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
                return  # The topic was created concurrently by another client.
            raise ConnectionError(
                f"Cannot use topic '{topic}' on Kafka at {kafka_servers}: {e.java_exception}. "
                "Check kafka_bootstrap_servers and that the address the broker advertises is reachable from here."
            ) from e
        finally:
            if admin is not None:
                admin.close()


    def initialize_streaming_collector(self, preprocess_config: Dict[str, Any] = {}) -> StreamingQuery | None:
        """Start a streaming query that copies events from a Kafka topic to S3.

        The events are parsed according to the JSON field mappings of the configuration and
        appended as JSON Lines files to the raw-events directory of the log (see
        ``get_steaming_collector_path``).

        Args:
            preprocess_config: Configuration of the run. Uses ``kafka_topic``,
                ``kafka_starting_offsets``, ``storage_namespace``, ``log_name``,
                ``raw_events_dir`` and the field mappings.

        Returns:
            The started streaming query.

        Raises:
            ConnectionError: If the Kafka brokers or the topic cannot be used.
        """
        logger.info("Setting up streaming from Kafka for log " + preprocess_config.get("log_name", "default_log") + "...")
        from pyspark.sql.functions import col, from_json
        
        # The incoming JSON uses the source field names, not the Event field names.
        schema = EventConfig.from_preprocess_config(preprocess_config, "json").get_source_schema()
        
        kafka_servers = self._resolve_kafka_servers()
        topic = preprocess_config.get("kafka_topic", "default_log")
        self._ensure_kafka_topic(kafka_servers, topic)

        namespace = preprocess_config.get("storage_namespace", "siesta")
        log_name = preprocess_config.get("log_name", "default_log")

        raw_events_streaming_df = (self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", kafka_servers)
            .option("subscribe", topic)
            # Applies only to the first run for a log; later runs resume from the checkpoint.
            .option("startingOffsets", preprocess_config.get("kafka_starting_offsets", "earliest"))
            .option("failOnDataLoss", "false")
            .load())

        # The event is carried as JSON in the value field of each Kafka record.
        parsed_events_df = raw_events_streaming_df.select(
            from_json(col("value").cast("string"), schema).alias("data")
        ).select("data.*")
        
        # A fixed trigger interval groups the events into fewer, larger files.
        streaming_query = (parsed_events_df
            .writeStream
            .queryName(f"collect_raw_events:{namespace}/{log_name}")
            .format("json")
            .option("path", self.get_steaming_collector_path(preprocess_config))
            .option("checkpointLocation", f"s3a://{namespace}/{log_name}/{self.config['checkpoint_dir']}/")
            .outputMode("append")
            .trigger(processingTime='10 seconds')
            .start())

        logger.info(f"Started streaming query from Kafka topic '{topic}' to S3.")
        return streaming_query
    
    def get_steaming_collector_path(self, preprocess_config: Dict[str, Any]) -> str:
        """Return the S3 URI of the directory to which the streaming collector writes raw events.

        Args:
            preprocess_config: Configuration of the run. Uses ``storage_namespace``,
                ``log_name`` and ``raw_events_dir`` (falling back to the system configuration).

        Returns:
            The URI ``s3a://<namespace>/<log_name>/<raw_events_dir>/``.
        """
        return f"s3a://{preprocess_config.get('storage_namespace', 'siesta')}/{preprocess_config.get('log_name', 'default_log')}/{preprocess_config.get('raw_events_dir') or self.config['raw_events_dir']}/"
    
    def get_checkpoint_location(self, metadata: MetaData, checkpoint_table: str = "example_table") -> str:
        """Return the S3 URI of the checkpoint directory of a streaming query.

        Args:
            metadata: Identifies the log.
            checkpoint_table: Name of the table that the streaming query writes (e.g.
                ``"sequence_table"``); each query has a separate checkpoint directory.

        Returns:
            The URI ``s3a://<namespace>/<log_name>/<checkpoint_dir>/<checkpoint_table>/``.
        """
        namespace = metadata.storage_namespace
        log_name = metadata.log_name
        return f"s3a://{namespace}/{log_name}/{self.config['checkpoint_dir']}/{checkpoint_table}/"


    def upload_file(self, preprocess_config: Dict[str, Any], local_path: str, destination_path: str) -> str:
        """Upload a local file to the ``batches/`` prefix of the log.

        Args:
            preprocess_config: Configuration of the run. Uses ``storage_namespace`` and
                ``log_name``.
            local_path: Path of the local file.
            destination_path: Name of the file in storage; any directory components are
                discarded.

        Returns:
            The s3a URI of the uploaded object.
        """
        
        key = destination_path
        if "/" in key:
            key = key.split("/")[-1]
        key = f"{preprocess_config.get('log_name', 'default_log')}/batches/{key}"
            
        logger.info(f"Uploading '{local_path}' to bucket '{preprocess_config.get('storage_namespace', 'siesta')}' with key '{key}'...")
        try:
            self.s3_client.upload_file(local_path, preprocess_config.get('storage_namespace', 'siesta'), key)
            logger.info("Upload successful.")
            
            return f"s3a://{preprocess_config.get('storage_namespace', 'siesta')}/{key}"
        except Exception as e:
            logger.info(f"Upload failed: {e}")
            raise
    
    def upload_file_object(self, preprocess_config: Dict[str, Any], file_obj: UploadFile, destination_path: str) -> str:
        """Upload the contents of an uploaded request file to the ``batches/`` prefix of the log.

        Args:
            preprocess_config: Configuration of the run. Uses ``storage_namespace`` and
                ``log_name``.
            file_obj: The uploaded file.
            destination_path: Name of the file in storage; any directory components are
                discarded.

        Returns:
            The s3a URI of the uploaded object.
        """
        
        key = destination_path
        if "/" in key:
            key = key.split("/")[-1]
        key = f"{preprocess_config.get('log_name', 'default_log')}/batches/{key}"

        logger.info(f"Uploading in-memory file to bucket '{preprocess_config.get('storage_namespace', 'siesta')}' with key '{key}'...")
        try:
            self.s3_client.upload_fileobj(file_obj.file, preprocess_config.get('storage_namespace', 'siesta'), key)
            logger.info("Upload successful.")
            
            return f"s3a://{preprocess_config.get('storage_namespace', 'siesta')}/{key}"
        except Exception as e:
            logger.info(f"Upload failed: {e}")
            raise
    
    # The uploaded files of a log are stored under batches/. A file that has not yet been
    # indexed is additionally marked by an empty object of the same name under pending_batches/.

    def _pending_key(self, metadata: MetaData, batch: str) -> str:
        """Return the object key of the pending marker of a batch."""
        return f"{metadata.log_name}/pending_batches/{batch}"

    def add_pending_batch(self, metadata: MetaData, batch: str) -> None:
        """Mark an uploaded file as pending by creating an empty marker object."""
        self.s3_client.put_object(Bucket=metadata.storage_namespace, Key=self._pending_key(metadata, batch), Body=b"")

    def list_pending_batches(self, metadata: MetaData) -> list[Dict[str, Any]]:
        """Return the pending batches of the log, sorted by name.

        An empty list is returned if the bucket does not exist.
        """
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

    def list_batches(self, metadata: MetaData) -> list[Dict[str, Any]]:
        """Return all files under the ``batches/`` prefix of the log, sorted by name (upload order)."""
        prefix = f"{metadata.log_name}/batches/"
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
                "path": f"s3a://{metadata.storage_namespace}/{prefix}{batch}",
                "uploaded_at": obj["LastModified"].isoformat(),
                "size": obj["Size"],
            }
            for obj in sorted(objects, key=lambda obj: obj["Key"])
            if obj["Key"] != prefix
        ]

    def download_batch(self, metadata: MetaData, batch: str, local_path: str) -> None:
        """Download a file under the ``batches/`` prefix of the log."""
        try:
            self.s3_client.download_file(metadata.storage_namespace, f"{metadata.log_name}/batches/{batch}", local_path)
        except ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NoSuchBucket"):
                raise FileNotFoundError(f"Log '{metadata.log_name}' has no file '{batch}'.") from e
            raise

    def remove_pending_batch(self, metadata: MetaData, batch: str, delete_file: bool = False) -> None:
        """Delete the pending marker of a batch and, if ``delete_file`` is set, the file itself."""
        self.s3_client.delete_object(Bucket=metadata.storage_namespace, Key=self._pending_key(metadata, batch))
        if delete_file:
            self.s3_client.delete_object(Bucket=metadata.storage_namespace, Key=f"{metadata.log_name}/batches/{batch}")

    def close_spark(self) -> None:
        """Stop the Spark session through ``SparkManager``.

        The boto3 client holds no resources that require explicit release.
        """
        SparkManager.shutdown()
        logger.info("Spark session closed.")
    
    
    def read_activity_index(self, metadata: MetaData) -> DataFrame:
        """Read the activity index of the log.

        Args:
            metadata: Identifies the log.

        Returns:
            The activity index (Event schema), or an empty DataFrame if the table does not exist.
        """
        try:
            # The table is read through Delta rather than as plain Parquet, which would also
            # include files that Delta has since replaced or rolled back.
            df = self.spark.read.format("delta").load(metadata.activity_index_path) # type: ignore
            logger.info(f"Read {df.count()} records from the Activity index table")
            return df
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Error reading Activity Index: {e}")
            return self.spark.createDataFrame([], schema=Event.get_schema()) # type: ignore

    
    ###########################################
    ############ Pairs Index Methods ##########
    ###########################################

    def read_pairs_index(self, metadata: Any) -> DataFrame:
        """Read the pairs index of the log, or an empty DataFrame if the table does not exist."""
        try:
            df = self.spark.read.format("delta").load(metadata.pairs_index_path)
            return df
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Error reading from {metadata.pairs_index_path}: {e}")
            return self.spark.createDataFrame([], schema=EventPair.get_schema())


    def write_pairs_index(self, new_pairs: DataFrame, metadata: MetaData) -> None:
        """Append newly extracted event pairs to the pairs index, partitioned by source activity.

        Args:
            new_pairs: The new event pairs (EventPair schema).
            metadata: Identifies the log.
        """
        try:
            new_pairs.write.partitionBy("source").format("delta").mode("append").save(metadata.pairs_index_path)
            logger.info(f"Wrote new pairs to {metadata.pairs_index_path}")
        except Exception as e:
            logger.error(f"Error writing IndexTable: {e}")
            raise
    
    ###########################################
    ######### Atomic Indexing Steps ###########
    ###########################################

    # Each indexing step has a JSON journal stored under <log_name>/indexing_journal/:
    #   {"batch_id": ..., "done": false, "tables": {"pairs_index": 12, ...}}
    # "tables" records the Delta version of each table written by the step, as it was before the
    # step began (None for a table that did not exist). While "done" is false, restoring these
    # versions undoes any part of the step that has already been written.

    def _journal_key(self, metadata: MetaData, step: str) -> str:
        """Return the object key of the journal of an indexing step."""
        return f"{metadata.log_name}/indexing_journal/{step}.json"

    def _read_journal(self, metadata: MetaData, step: str) -> Dict[str, Any] | None:
        """Return the journal of an indexing step, or None if it does not exist."""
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
        """Overwrite the journal of an indexing step."""
        self.s3_client.put_object(
            Bucket=metadata.storage_namespace,
            Key=self._journal_key(metadata, step),
            Body=json.dumps({"batch_id": batch_id, "done": done, "tables": tables}).encode(),
        )

    def _table_version(self, metadata: MetaData, table: str) -> int | None:
        """Return the current Delta version of a table, or None if the table does not exist."""
        path = getattr(metadata, self._ADMIN_TABLES[table][0])
        if not DeltaTable.isDeltaTable(self.spark, path):
            return None
        return DeltaTable.forPath(self.spark, path).history(1).select("version").first()[0]

    def _restore_tables(self, metadata: MetaData, versions: Dict[str, int | None]) -> None:
        """Restore each table to the recorded Delta version.

        A table recorded with version None did not exist before the step, so its contents
        are deleted.
        """
        for table, version in versions.items():
            current = self._table_version(metadata, table)
            if current == version:
                continue
            delta_table_path = getattr(metadata, self._ADMIN_TABLES[table][0])
            delta_table = DeltaTable.forPath(self.spark, delta_table_path)
            if version is None:
                delta_table.delete()  # The table was created by the unfinished step.
            else:
                delta_table.restoreToVersion(version)
            logger.warning(f"Rolled back {table} of log '{metadata.log_name}' after an unfinished indexing step.")
            # Spark may still hold cached contents from before the rollback.
            self.spark.catalog.refreshByPath(delta_table_path)

    def begin_indexing_step(self, metadata: MetaData, step: str, batch_id: Any, tables: list[str]) -> bool:
        """Record the current table versions in the journal of the step.

        See ``StorageManager.begin_indexing_step``.
        """
        journal = self._read_journal(metadata, step)
        if journal and journal["done"] and journal["batch_id"] == batch_id:
            return False
        if journal and not journal["done"]:
            self._restore_tables(metadata, journal["tables"])
        versions = {table: self._table_version(metadata, table) for table in tables}
        self._write_journal(metadata, step, batch_id, done=False, tables=versions)
        return True

    def end_indexing_step(self, metadata: MetaData, step: str, batch_id: Any) -> None:
        """Mark the journal of the step as done for ``batch_id``."""
        self._write_journal(metadata, step, batch_id, done=True, tables={})

    def rollback_indexing_step(self, metadata: MetaData, step: str) -> None:
        """Restore the tables of an unfinished step and mark its journal as done."""
        journal = self._read_journal(metadata, step)
        if journal and not journal["done"]:
            self._restore_tables(metadata, journal["tables"])
            self._write_journal(metadata, step, batch_id=None, done=True, tables={})

    def get_indexing_step_state(self, metadata: MetaData, step: str, batch_id: Any = None) -> str | None:
        """Return the state of the step according to its journal.

        See ``StorageManager.get_indexing_step_state``.
        """
        journal = self._read_journal(metadata, step)
        if journal is None or batch_id not in (None, journal["batch_id"]):
            return None
        return "done" if journal["done"] else "unfinished"

    ###########################################
    ########## MetaData Table Methods #########
    ###########################################

    def read_metadata_table(self, metadata: MetaData) -> MetaData:
        """Fill ``metadata`` with the statistics stored in the metadata table of the log.

        The counters are reset to zero and the timestamps to None first, so these defaults
        remain if the table does not exist or is empty.

        Args:
            metadata: Identifies the log; updated in place.

        Returns:
            The updated ``metadata``.
        """

        log_name = metadata.log_name

        metadata.trace_count = 0
        metadata.event_count = 0
        metadata.pair_count = 0
        metadata.first_timestamp = None
        metadata.last_timestamp = None
        metadata.last_mined_timestamp = None
        try:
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
        """Overwrite the metadata table of the log with a single row built from ``metadata``.

        Args:
            metadata: The metadata to store.
        """
        metadata_dict = metadata.to_dict()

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
        """Merge events into the sequence table, skipping events that are already stored.

        An event is considered stored if a row with the same trace, activity and position
        exists, so that a batch can be written again after a failure.

        Args:
            events_df: The events to add (Event schema).
            metadata: Identifies the log.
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
        """Read the sequence table of the log.

        Args:
            metadata: Identifies the log.
            filter_out: If ``"mined"`` and ``metadata.last_mined_timestamp`` is set, only events
                with a later ``start_timestamp`` are returned. Other values are ignored.

        Returns:
            The events (Event schema), or an empty DataFrame if the table does not exist.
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
        """Read the trace metadata table, or an empty DataFrame if the table does not exist."""
        try:
            df = self.spark.read.format("delta").load(metadata.trace_metadata_table_path)
            return df
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Error reading from {metadata.trace_metadata_table_path}: {e}")
            return self.spark.createDataFrame([], schema=Trace_metadata_table_schema)
    
    def write_trace_metadata_table(self, trace_metadata_df: DataFrame, metadata: Any) -> None:
        """Overwrite the trace metadata table with ``trace_metadata_df``."""
        try:
            trace_metadata_df.write \
                .format("delta") \
                .mode("overwrite") \
                .save(metadata.trace_metadata_table_path)  
        except Exception as e:
            logger.info(f"Error writing on {metadata.trace_metadata_table_path}: {e}")
            raise


    ###########################################
    ######### Activity Index Methods ##########
    ###########################################
    def write_activity_index(self, events_df: DataFrame, metadata: MetaData, batch_id: int | None = None) -> None:
        """Append events to the activity index, partitioned by activity.

        Args:
            events_df: The events to add.
            metadata: Identifies the log.
            batch_id: The streaming micro-batch to which the events belong. If given, a batch
                that has already been written is skipped.
        """        
        try:
            writer = events_df.write \
                .format("delta") \
                .partitionBy("activity") \
                .mode("append") \
                .option("mergeSchema", "true")
            if batch_id is not None:
                # Delta skips a write whose txnVersion is not greater than the last one committed
                # with the same txnAppId, which makes the write idempotent per micro-batch.
                writer = writer.option("txnAppId", "siesta_activity_index").option("txnVersion", batch_id)
            writer.save(metadata.activity_index_path)
            
        except Exception as e:
            logger.info(f"Error writing on {metadata.activity_index_path}: {e}")
            raise

    #################################################
    ########## Last Checked Table Methods ###########
    #################################################
    def write_last_checked_table(self, last_checked: DataFrame, metadata: MetaData) -> None:
        """Upsert last-checked entries, keyed by (trace_id, source, target).

        Args:
            last_checked: For each event type pair of each affected trace, the timestamp and
                position at which its last occurrence ended.
            metadata: Identifies the log.
        """
        try:
            # A merge is used instead of an overwrite because a batch covers only the traces it
            # contains; losing the entries of other traces would cause their pairs to be
            # extracted again the next time those traces are extended.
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
        """Read the last-checked table of the log.

        Args:
            metadata: Identifies the log.

        Returns:
            The last-checked entries per event type pair and trace, or an empty DataFrame if
            the table does not exist.
        """
        try:
            df = self.spark.read.format("delta").load(metadata.last_checked_table_path)
            if "last_checked_position" not in df.columns:  # The table predates this column.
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
        """Read the count table of the log, or an empty DataFrame if the table does not exist."""
        try:
            df = self.spark.read.format("delta").load(metadata.count_table_path)
            return df
        except Exception as e:
            if not _is_missing_table(e):
                raise
            logger.info(f"Error reading Count table: {e}")
            return self.spark.createDataFrame([], schema=count_table_schema)

    def write_count_table(self, count_df:DataFrame, metadata:MetaData) -> None:
        """Merge the statistics of newly indexed pairs into the count table.

        For an existing (source, target) row, durations, completions and squared durations
        are summed and the minimum and maximum durations combined; new pairs are inserted.

        Args:
            count_df: Statistics of the newly indexed pairs only, one row per (source, target).
            metadata: Identifies the log.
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
        """Return the names of all buckets accessible to the S3 client.

        Returns:
            The bucket names, or an empty list if the buckets cannot be listed.
        """
        try:
            response = self.s3_client.list_buckets()
            return [b["Name"] for b in response.get("Buckets", [])]
        except ClientError as e:
            logger.error(f"Error listing buckets: {e}")
            return []

    def list_logs(self, storage_namespace: str) -> list[str]:
        """Return the names of the logs (top-level prefixes) in a bucket.

        Args:
            storage_namespace: Name of the bucket.

        Returns:
            The log names, or an empty list if the bucket cannot be listed.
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
        """Return whether the log has a sequence table.

        Args:
            task_config: Configuration containing ``log_name`` and ``storage_namespace``.

        Returns:
            True if at least one object exists under the sequence table prefix of the log;
            False otherwise, including when the bucket cannot be listed.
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
        """Delete every object under a prefix of a bucket, or every object if the prefix is empty.

        Returns:
            True on success, False if an S3 request failed.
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
        """Delete all objects under the prefix of the log and invalidate the Spark caches of its tables.

        Returns:
            True if all objects were deleted, False otherwise.
        """
        namespace = metadata.storage_namespace
        prefix = f"{metadata.log_name}/"
        deleted = self._delete_prefix(namespace, prefix)
        # The objects were deleted outside Spark, so cached Delta logs and file listings of the
        # tables must be invalidated to prevent later reads from returning the deleted data.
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
        """Delete a bucket together with all objects in it.

        Returns:
            True if the bucket was deleted, False otherwise.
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
        """Return the names of the tables available to ``read_table``.

        The list is the same for every log; a table that does not exist reads as empty.
        """
        return list(self._ADMIN_TABLES.keys())

    def read_table(self, metadata: MetaData, table_name: str) -> DataFrame:
        """Read a table of the log by name, for administrative access.

        Args:
            metadata: Identifies the log.
            table_name: One of the names returned by ``list_tables``.

        Returns:
            The contents of the table, or an empty DataFrame if it cannot be read.

        Raises:
            ValueError: If ``table_name`` is not a known table.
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
        """Overwrite the Parquet dataset at ``path`` with ``df``, exempt from task cancellation.

        An overwrite deletes the existing files before writing the new ones, so cancelling it
        midway would lose the stored constraints.
        """
        with uncancellable():
            df.write.parquet(path=path, mode="overwrite")

    def read_positional_constraints(self, metadata: MetaData) -> DataFrame:
        """Read the stored positional (init/end) constraints.

        See ``StorageManager.read_positional_constraints``. Any read failure yields an empty
        DataFrame.
        """
        try:
            c = self.spark.read.parquet(metadata.positional_constraints_path)
            logger.info(f"Read positional constraints from {metadata.positional_constraints_path}.")
            return c.select("template", "source", "trace_id")
        except Exception as _:
            logger.info(f"No existing positional constraints found at {metadata.positional_constraints_path}. Returning empty DataFrame.")
            return self.spark.createDataFrame([], schema=ConstraintEntry.get_schema()).select("template", "source", "trace_id")
        
    def write_positional_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        """Overwrite the stored positional constraints with ``df`` (ConstraintEntry schema)."""
        try:
            df = self._complete_schema(df, ConstraintEntry.get_schema())
            self._overwrite_parquet(df, metadata.positional_constraints_path)
            logger.info(f"Wrote positional constraints to {metadata.positional_constraints_path}.")
        except Exception as e:
            logger.error(f"Error writing positional constraints to {metadata.positional_constraints_path}: {e}")
            raise

    def read_existential_constraints(self, metadata: MetaData) -> DataFrame:
        """Read the stored existential constraints, or an empty DataFrame if none can be read."""
        try:
            df = self.spark.read.parquet(metadata.existential_constraints_path)
            logger.info(f"Read existential constraints from {metadata.existential_constraints_path}.")
            return df.select("template", "source", "occurrences", "trace_id")
        except Exception as _:
            logger.info(f"No existing existential constraints found at {metadata.existential_constraints_path}. Returning empty DataFrame.")
            return self.spark.createDataFrame([], schema=ConstraintEntry.get_schema()).select("template", "source", "occurrences", "trace_id")
    
    def write_existential_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        """Overwrite the stored existential constraints with ``df`` (ConstraintEntry schema)."""
        try:
            df = self._complete_schema(df, ConstraintEntry.get_schema())
            self._overwrite_parquet(df, metadata.existential_constraints_path)
            logger.info(f"Wrote existential constraints to {metadata.existential_constraints_path}.")
        except Exception as e:
            logger.error(f"Error writing existential constraints to {metadata.existential_constraints_path}: {e}")
            raise
    
    def read_ordered_constraints(self, metadata: MetaData) -> DataFrame:
        """Read the stored ordered constraints, or an empty DataFrame if none can be read."""
        try:
            df = self.spark.read.parquet(metadata.ordered_constraints_path)
            logger.info(f"Read ordered constraints from {metadata.ordered_constraints_path}.")
            return df.select("template", "source", "target", "trace_id")
        except Exception as _:
            logger.info(f"No existing ordered constraints found at {metadata.ordered_constraints_path}. Returning empty DataFrame.")
            return self.spark.createDataFrame([], schema=ConstraintEntry.get_schema()).select("template", "source", "target", "trace_id")
    
    def write_ordered_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        """Overwrite the stored ordered constraints with ``df`` (ConstraintEntry schema)."""
        try:
            df = self._complete_schema(df, ConstraintEntry.get_schema())
            self._overwrite_parquet(df, metadata.ordered_constraints_path)
            logger.info(f"Wrote ordered constraints to {metadata.ordered_constraints_path}.")
        except Exception as e:
            logger.error(f"Error writing ordered constraints to {metadata.ordered_constraints_path}: {e}")
            raise

    def read_unordered_constraints(self, metadata: MetaData) -> DataFrame:
        """Read the stored unordered constraints, or an empty DataFrame if none can be read."""
        try:
            df = self.spark.read.parquet(metadata.unordered_constraints_path)
            logger.info(f"Read unordered constraints from {metadata.unordered_constraints_path}.")
            return df.select("template", "source", "target", "trace_id")
        except Exception as _:
                logger.info(f"No existing unordered constraints found at {metadata.unordered_constraints_path}. Returning empty DataFrame.")
                return self.spark.createDataFrame([], schema=ConstraintEntry.get_schema()).select("template", "source", "target", "trace_id")
        
    def write_unordered_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        """Overwrite the stored unordered constraints with ``df`` (ConstraintEntry schema)."""
        try:
            df = self._complete_schema(df, ConstraintEntry.get_schema())
            self._overwrite_parquet(df, metadata.unordered_constraints_path)
            logger.info(f"Wrote unordered constraints to {metadata.unordered_constraints_path}.")
        except Exception as e:
            logger.error(f"Error writing unordered constraints to {metadata.unordered_constraints_path}: {e}")
            raise        

    def read_negation_constraints(self, metadata: MetaData) -> DataFrame:
        """Read the stored negation constraints, or an empty DataFrame if none can be read."""
        try:
            df = self.spark.read.parquet(metadata.negation_constraints_path)
            logger.info(f"Read negation constraints from {metadata.negation_constraints_path}.")
            return df.select("template", "source", "target", "trace_id")
        except Exception as _:
            logger.info(f"No existing negation constraints found at {metadata.negation_constraints_path}. Returning empty DataFrame.")
            return self.spark.createDataFrame([], schema=ConstraintEntry.get_schema()).select("template", "source", "target", "trace_id")

    def write_negation_constraints(self, metadata: MetaData, df: DataFrame) -> None:
        """Overwrite the stored negation constraints with ``df`` (ConstraintEntry schema)."""
        try:
            df = self._complete_schema(df, ConstraintEntry.get_schema())
            self._overwrite_parquet(df, metadata.negation_constraints_path)
            logger.info(f"Wrote negation constraints to {metadata.negation_constraints_path}.")
        except Exception as e:
            logger.error(f"Error writing negation constraints to {metadata.negation_constraints_path}: {e}")
            raise

    def read_all_activity_pairs(self, metadata: MetaData) -> DataFrame:
        """Read the Delta table of all activity pairs, or an empty DataFrame if it cannot be read."""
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
        """Overwrite the Delta table of all activity pairs with ``df``."""
        try:
            df.write.format("delta").mode("overwrite").save(metadata.all_activity_pairs_path)
            logger.info(f"Wrote all_activity_pairs to {metadata.all_activity_pairs_path}.")
        except Exception as e:
            logger.error(f"Error writing all_activity_pairs to {metadata.all_activity_pairs_path}: {e}")
            raise
