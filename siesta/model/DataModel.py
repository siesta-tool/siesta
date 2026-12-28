"""Event data model: the mapping of source attributes to event fields, the event, event pair
and trace classes, and the Spark schemas of the sequence-related tables.
"""
from datetime import datetime
from typing import Optional
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, MapType, DoubleType, FloatType
import logging
logger = logging.getLogger(__name__)

DEFAULT_COMPOSITE_SEPARATOR = "::"


class EventConfig:
    """Mapping of the attributes of a source log to the fields of ``Event``.

    Instances are normally built from the ``field_mappings`` entry of a configuration with
    ``from_preprocess_config``. A field may map to one source key, to several source keys
    (a composite field, whose values are joined with ``composite_separator``), or to none
    (a computed field, such as the position of an event).
    """
    
    def __init__(self,
                 field_mappings: dict[str, Optional[str | list[str]]],
                 trace_level_fields: set[str],
                 timestamp_fields: set[str],
                 attributes_mapping: Optional[list[str]] = None,
                 composite_separator: str = DEFAULT_COMPOSITE_SEPARATOR):
        """Initialise the mapping.

        Args:
            field_mappings: Maps each Event field name to its source key (str), to a list
                of source keys whose values are joined with ``composite_separator``, or to
                None for a computed field.
            trace_level_fields: Fields read from the trace rather than from the event.
            timestamp_fields: Fields whose values are parsed as timestamps.
            attributes_mapping: Source keys stored in the ``attributes`` map of each event.
                None or an empty list stores no attributes; ``["*"]`` stores all unmapped keys.
            composite_separator: Separator for the values of a composite field.
        """
        self.field_mappings = field_mappings
        self.trace_level_fields = trace_level_fields
        self.timestamp_fields = timestamp_fields
        self.attributes_mapping = attributes_mapping
        self.composite_separator = composite_separator

    @staticmethod
    def from_preprocess_config(config: dict, log_format: str = 'xes') -> 'EventConfig':
        """Build the mapping for a log format from a configuration.

        The mappings are taken from ``config["field_mappings"][log_format]``, whose
        ``attributes`` entry becomes the attributes mapping. If no mappings are configured
        for the format, the standard XES attribute names are used.

        Args:
            config: The configuration; ``trace_level_fields``, ``timestamp_fields`` and
                ``composite_separator`` are read from it as well.
            log_format: The key of the format in ``field_mappings`` (``"xes"``, ``"csv"``,
                ``"json"`` or a custom key).

        Returns:
            The mapping for the format.

        Raises:
            Exception: If a mapping names a field that ``Event`` does not have.
        """
        field_mappings = config.get('field_mappings', {}).get(log_format, {}).copy()

        attributes_mapping = field_mappings.pop('attributes', None)

        if not field_mappings:
            # Standard XES names. trace_id is a trace-level field, so its "concept:name"
            # refers to the trace, while that of activity refers to the event.
            field_mappings = {
                'activity': 'concept:name',
                'trace_id': 'concept:name',
                'position': None,
                'start_timestamp': 'time:timestamp'
            }
        
        expected_attrs = set(dir(Event()))
        field_mappings_keys = set(field_mappings.keys())
        if not field_mappings_keys <= expected_attrs:
            logger.error(f"Given field mappings: {field_mappings_keys}")
            logger.error(f"Expected Event fields: {expected_attrs}")
            raise Exception("Incompatible field mappings given in Config")
        
        return EventConfig(
            field_mappings=field_mappings,
            trace_level_fields=set(config.get('trace_level_fields', ['trace_id'])),
            timestamp_fields=set(config.get('timestamp_fields', ['start_timestamp'])),
            attributes_mapping=attributes_mapping,
            composite_separator=config.get('composite_separator', DEFAULT_COMPOSITE_SEPARATOR)
        )

    @staticmethod
    def as_source_keys(mapping: Optional[str | list[str]]) -> list[str]:
        """Return the source keys of a mapping value as an ordered list.

        Accepts the single-key form (str), the composite form (list of str) and the computed
        form (None or empty), which yields an empty list; empty keys are discarded.
        """
        if mapping is None:
            return []
        if isinstance(mapping, str):
            return [mapping]
        return [k for k in mapping if k]

    def get_source_keys(self, field_name: str) -> list[str]:
        """Return the ordered source keys of an Event field, or an empty list for a computed field."""
        return self.as_source_keys(self.field_mappings.get(field_name))

    def all_source_keys(self) -> set[str]:
        """Return every source key referenced by the field mappings, including composite components."""
        return {k for v in self.field_mappings.values() for k in self.as_source_keys(v)}

    def is_composite_field(self, field_name: str) -> bool:
        """Return whether a field is composed of more than one source key."""
        return len(self.get_source_keys(field_name)) > 1

    def get_event_fields(self) -> dict[str, Optional[str | list[str]]]:
        """Return the mappings of the event-level fields."""
        return {k: v for k, v in self.field_mappings.items() if k not in self.trace_level_fields}

    def get_trace_fields(self) -> dict[str, Optional[str | list[str]]]:
        """Return the mappings of the trace-level fields."""
        return {k: v for k, v in self.field_mappings.items() if k in self.trace_level_fields}

    def is_timestamp_field(self, field_name: str) -> bool:
        """Return whether the values of a field are parsed as timestamps."""
        return field_name in self.timestamp_fields

    def is_computed_field(self, field_name: str) -> bool:
        """Return whether a field is computed rather than read from the source."""
        return not self.get_source_keys(field_name)

    def get_event_schema(self) -> StructType:
        """Return a schema with one nullable string column per mapped Event field."""
        return StructType([StructField(str(x), StringType(), True) for x in self.field_mappings.keys()])
    
    def get_source_schema(self) -> StructType:
        """Return the schema of the raw source records, with one nullable string column per source key.

        The columns comprise the source keys of the field mappings followed by the keys of the
        attributes mapping (excluding ``"*"``), each listed once.
        """
        fields = []
        seen = set()
        for event_field, source_field in self.field_mappings.items():
            # A computed field contributes no column; a composite field contributes one per component.
            for source_key in self.as_source_keys(source_field):
                if source_key not in seen:
                    fields.append(StructField(str(source_key), StringType(), True))
                    seen.add(source_key)
        for attr in (self.attributes_mapping or []):
            if attr == "*" or attr in seen:
                continue
            fields.append(StructField(str(attr), StringType(), True))
            seen.add(attr)
        return StructType(fields)
    
    def __reduce__(self):
        """Pickle the mapping by its constructor arguments (used when Spark serialises it)."""
        return (self.__class__, (self.field_mappings, self.trace_level_fields,
                             self.timestamp_fields, self.attributes_mapping,
                             self.composite_separator))


class Event:
    """An event of a trace: its activity, trace, position within the trace, start timestamp and attributes."""

    activity: str
    
    trace_id: str
    position: int
    
    start_timestamp: Optional[int]

    attributes: Optional[dict[str, str | int | float | bool]]

    def __init__(self, activity: str = None, trace_id: str = None, position: int = None,
                 start_timestamp: Optional[int] = None, attributes: Optional[dict] = None, **kwargs):
        self.activity = activity
        self.trace_id = trace_id
        self.position = position
        self.start_timestamp = start_timestamp
        self.attributes = attributes if attributes else {}
        
        # Additional fields are set as attributes, so that mappings may define extra fields.
        for key, value in kwargs.items():
            setattr(self, key, value)
    
    @classmethod
    def from_dict(cls, data: dict) -> 'Event':
        """Create an Event from a dictionary; keys other than the standard fields become attributes of the object."""
        return cls(**data)

    @staticmethod
    def get_schema() -> StructType:
        """Return the Spark schema of an event, which is also that of the sequence table."""
        return StructType([
            StructField("activity", StringType(), False),
            StructField("trace_id", StringType(), True),
            StructField("position", IntegerType(), False),
            StructField("start_timestamp", IntegerType(), True),
            StructField("attributes", MapType(StringType(), StringType()), True)
        ])

    def to_dict(self) -> dict:
        """Return the standard fields of the event as a dictionary."""
        r = {
            "activity": self.activity,
            "trace_id": self.trace_id if self.trace_id else None,
            "position": self.position,
            "start_timestamp": self.start_timestamp,
            "attributes": self.attributes if self.attributes else {}
        }
        return r


class EventPair:
    """A pair of events of the same trace, in which ``source`` precedes ``target``."""

    source: Event
    target: Event
    @property
    def trace_id(self) -> str:
        return self.source.trace_id
    @property
    def start_position(self) -> int:
        return self.source.position
    @property
    def end_position(self) -> int:
        return self.target.position
    @property
    def start_timestamp(self) -> Optional[int]:
        return self.source.start_timestamp
    
    @property
    def position_diff(self) -> int:
        return self.target.position - self.source.position
    @property
    def start_timestamp_diff(self) -> Optional[int]:
        if self.source.start_timestamp and self.target.start_timestamp:
            return self.target.start_timestamp - self.source.start_timestamp
        return None

    def to_dict(self) -> dict:
        """Return both events and their position and timestamp differences as a dictionary."""
        return {
            "source": self.source.to_dict() if self.source else None,
            "target": self.target.to_dict() if self.target else None,
            "position_diff": self.position_diff,
            "start_timestamp_diff": self.start_timestamp_diff
        }
    
    @staticmethod
    def get_schema() -> StructType:
        """Return the Spark schema of the pairs index, in which source and target are activities."""
        return StructType([
            StructField("source", StringType(), False),
            StructField("target", StringType(), False),
            StructField("trace_id", StringType(), False),
            StructField("source_timestamp", IntegerType(), False),
            StructField("target_timestamp", IntegerType(), False),
            StructField("source_position", IntegerType(), False),
            StructField("target_position", IntegerType(), False),
            StructField("source_attributes", MapType(StringType(), StringType()), True),
            StructField("target_attributes", MapType(StringType(), StringType()), True)
        ])



class Trace:
    """A trace: the ordered events of a single case."""

    events: list[Event]
    @property
    def trace_id(self) -> str:
        return self.events[0].trace_id
    @property
    def start_position(self) -> int:
        return 0
    @property
    def end_position(self) -> int:
        return len(self.events) - 1
    @property
    def start_timestamp(self) -> Optional[int]:
        if self.events[0].start_timestamp:
            return self.events[0].start_timestamp
        return None
    
    def to_dict(self) -> dict:
        """Return the trace and its events as a dictionary."""
        return {
            "trace_id": self.trace_id,
            "events": [event.to_dict() for event in self.events] if self.events else [],
            "start_position": self.start_position,
            "end_position": self.end_position,
            "start_timestamp": self.start_timestamp
        }
    

# Schema of the last-checked table: for each trace and event type pair, the timestamp and
# position at which the last indexed occurrence of the pair ended.
Last_Checked_table_schema = StructType([
            StructField("trace_id", StringType(), True),
            StructField("source", StringType(), False),
            StructField("target", StringType(), False),
            StructField("last_checked_moment", IntegerType(), False),
            # Null in rows written before this column was introduced.
            StructField("last_checked_position", IntegerType(), True)
])

# Schema of the count table: duration statistics and number of completions per event type pair.
count_table_schema = StructType([
    StructField("source", StringType(), False),
    StructField("target", StringType(), False),
    StructField("total_duration", FloatType(), False),
    StructField("total_completions", IntegerType(), False),
    StructField("min_duration", FloatType(), False),
    StructField("max_duration", FloatType(), False),
    StructField("sum_squared_duration", DoubleType(), False),
])

# Schema of the trace metadata table: the highest position assigned in each trace, after which
# the positions of newly appended events continue.
Trace_metadata_table_schema = StructType([
    StructField("trace_id", StringType(), False),
    StructField("max_pos", IntegerType(), True)
])