"""Storage model: the metadata of a log, including the locations of its tables, and the row
types of the stored tables and constraints.
"""
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from . import DataModel
import xxhash

class MetaData:
    """Identity, statistics and table locations of a log.

    A log is identified by its storage namespace and name. The statistics (counts and
    timestamps) are those stored in the metadata table and are set by
    ``StorageManager.read_metadata_table``.
    """

    log_name: str
    storage_namespace: str
    storage_type: str
    
    trace_count: int
    event_count: int

    pair_count: int

    first_timestamp: int
    last_timestamp: int
    last_mined_timestamp: int

    # Locations of the tables of the log in S3.
    @property
    def s3_pairs_index(self) -> str:
        return f"s3a://{self.storage_namespace}/{self.log_name}/pairs_index"
    @property
    def s3_sequence_table(self) -> str:
        return f"s3a://{self.storage_namespace}/{self.log_name}/sequence_table"
    @property
    def s3_metadata_table(self) -> str:
        return f"s3a://{self.storage_namespace}/{self.log_name}/metadata_table"
    @property
    def s3_activity_index(self) -> str:
        return f"s3a://{self.storage_namespace}/{self.log_name}/activity_index"
    @property
    def s3_count_table(self) -> str:
        return f"s3a://{self.storage_namespace}/{self.log_name}/count_table"
    @property
    def s3_last_checked_table(self) -> str:
        return f"s3a://{self.storage_namespace}/{self.log_name}/last_checked_table"
    @property
    def s3_trace_metadata_table(self) -> str:
        return f"s3a://{self.storage_namespace}/{self.log_name}/trace_metadata_table"
    @property
    def s3_mining(self) -> str:
        return f"s3a://{self.storage_namespace}/{self.log_name}/declare_constraints/"
    @property
    def s3_positional_constraints(self) -> str:
        return self.s3_mining + "positional.parquet"
    @property
    def s3_existential_constraints(self) -> str:
        return self.s3_mining + "existential.parquet"
    @property
    def s3_ordered_constraints(self) -> str:
        return self.s3_mining + "ordered.parquet"
    @property
    def s3_unordered_constraints(self) -> str:
        return self.s3_mining + "unordered.parquet"
    @property
    def s3_negation_constraints(self) -> str:
        return self.s3_mining + "negation.parquet"
    @property
    def s3_all_activity_pairs(self) -> str:
        return self.s3_mining + "all_activity_pairs"
    
    # Locations used by the storage managers. Each property returns the location for the
    # configured storage type, or an empty string if the type is not supported.
    @property
    def pairs_index_path(self) -> str:
        return self.s3_pairs_index if self.storage_type == "s3" else ""
    @property
    def sequence_table_path(self) -> str:
        return self.s3_sequence_table if self.storage_type == "s3" else ""
    @property
    def metadata_table_path(self) -> str:
        return self.s3_metadata_table if self.storage_type == "s3" else ""
    @property
    def activity_index_path(self) -> str:
        return self.s3_activity_index if self.storage_type == "s3" else ""
    @property
    def count_table_path(self) -> str:
        return self.s3_count_table if self.storage_type == "s3" else ""
    @property
    def last_checked_table_path(self) -> str:
        return self.s3_last_checked_table if self.storage_type == "s3" else ""
    @property
    def trace_metadata_table_path(self) -> str:
        return self.s3_trace_metadata_table if self.storage_type == "s3" else ""

########################################################

    @property
    def mining_path(self) -> str:
        return self.s3_mining if self.storage_type == "s3" else ""
    @property
    def positional_constraints_path(self) -> str:
        return self.s3_positional_constraints if self.storage_type == "s3" else ""
    @property
    def existential_constraints_path(self) -> str:
        return self.s3_existential_constraints if self.storage_type == "s3" else ""
    @property
    def ordered_constraints_path(self) -> str:
        return self.s3_ordered_constraints if self.storage_type == "s3" else ""
    @property
    def unordered_constraints_path(self) -> str:
        return self.s3_mining + "unordered.parquet" if self.storage_type == "s3" else ""
    @property
    def negation_constraints_path(self) -> str:
        return self.s3_negation_constraints if self.storage_type == "s3" else ""
    @property
    def all_activity_pairs_path(self) -> str:
        return self.s3_all_activity_pairs if self.storage_type == "s3" else ""


    def __init__(self, storage_namespace: str = "siesta", storage_type: str = "s3", log_name: str = "default_log"):
        """Identify a log; the statistics are left unset."""
        self.storage_namespace = storage_namespace
        self.log_name = log_name
        self.storage_type = storage_type

    @staticmethod
    def get_schema() -> StructType:
        """Return the Spark schema of the metadata table."""
        return StructType([
            StructField("log_name", StringType(), False),
            StructField("storage_namespace", StringType(), False),
            StructField("trace_count", IntegerType(), False),
            StructField("event_count", IntegerType(), False),
            StructField("pair_count", IntegerType(), False),
            StructField("first_timestamp", IntegerType(), True),
            StructField("last_timestamp", IntegerType(), True),
            StructField("last_mined_timestamp", IntegerType(), True),
        ])

    def to_dict(self) -> dict:
        """Return the row of the metadata table; unset counters are 0 and unset timestamps None."""
        return {
            "log_name": self.log_name,
            "storage_namespace": self.storage_namespace,
            "trace_count": getattr(self, 'trace_count', 0),
            "event_count": getattr(self, 'event_count', 0),
            "pair_count": getattr(self, 'pair_count', 0),
            "first_timestamp": getattr(self, 'first_timestamp', None),
            "last_timestamp": getattr(self, 'last_timestamp', None),
            "last_mined_timestamp": getattr(self, 'last_mined_timestamp', None),
        }
    
    def __str__(self) -> str:
        return self.to_dict().__str__()


class IndexTableEntry(DataModel.EventPair):
    """An entry of the pairs index."""

    def to_dict(self) -> dict:
        return super().to_dict()
    # @property
    # def trace_id(self) -> str:
    #     if self.source.trace_id != self.target.trace_id:
    #         raise ValueError("Source and target events do not belong to the same trace.")
    #     return self.source.trace_id

class SequenceTableEntry(DataModel.Event):
    """An entry of the sequence table."""

    @staticmethod
    def get_schema() -> StructType:
        """Return the Spark schema of the sequence table, which is that of ``Event``."""
        return DataModel.Event.get_schema()
    
    def to_dict(self) -> dict:
        return super().to_dict()


class ConstraintEntry:
    """A row of the stored Declare constraints: one constraint satisfied in one trace.

    ``target`` is set only for binary templates and ``occurrences`` only for existential ones.
    """

    template: str
    source: str
    trace_id: str
    target: str | None
 
    occurrences: int | None
 

    def __init__(self):
        self.template = ""
        self.source = ""
        self.trace_id = ""
        self.target = None
        self.occurrences = None

    def to_dict(self) -> dict:
        """Return the entry as a dictionary."""
        return {
            "template": self.template,
            "source": self.source,
            "trace_id": self.trace_id,
            "target": self.target,
            "occurrences": self.occurrences,
        }
    
    @staticmethod
    def get_schema() -> StructType:
        """Return the Spark schema of the stored constraint files."""
        return StructType([
            StructField("template", StringType(), False),
            StructField("source", StringType(), False),
            StructField("trace_id", StringType(), False),
            StructField("target", StringType(), True),
            StructField("occurrences", IntegerType(), True),
        ])

def hash_str(string: str) -> int:
    """Return a deterministic 128-bit integer hash (xxHash128) of the UTF-8 encoding of a string."""
    hash_bytes = xxhash.xxh128(string.encode('utf-8')).digest()
    return int.from_bytes(hash_bytes, byteorder='big')
