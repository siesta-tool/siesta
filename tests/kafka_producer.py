#!/usr/bin/env python3
"""Command-line utility that sends events to a Kafka topic for streaming indexing.

Events are read from a JSON Lines file or generated as samples according to the configured
field mappings. Each message is keyed by its trace identifier. Requires a reachable Kafka broker.
"""

import json
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, Optional
from confluent_kafka import Producer

# The defaults are the system configuration merged with the index module configuration.
# The repository root is added to the import path, so that the script can be run directly
# from any working directory.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from siesta.core.config import DEFAULT_SYSTEM_CONFIG
from siesta.modules.indexing.config import DEFAULT_INDEX_CONFIG
DEFAULT_SYSTEM_CONFIG = DEFAULT_SYSTEM_CONFIG | DEFAULT_INDEX_CONFIG

def load_config(config_path: Optional[str] = None) -> Dict[str, Any]:
    """Load the configuration from a JSON file, or return the default configuration.
    
    Args:
        config_path: Path to the configuration file. If None or if the file does not exist,
            the default system and index configuration is used.
        
    Returns:
        The configuration dictionary.
    """
    if config_path and Path(config_path).exists():
        with open(config_path, 'r') as f:
            return json.load(f)
    elif config_path:
        print(f"Warning: Config file '{config_path}' not found, using the default system and index configuration")
    
    return DEFAULT_SYSTEM_CONFIG


def get_json_field_mappings(config: Dict[str, Any]) -> Dict[str, str]:
    """Return the JSON field mappings of the configuration, falling back to the CSV mappings.
    
    Args:
        config: Configuration dictionary.
        
    Returns:
        A dictionary mapping Event field names to JSON field names.
    """
    field_mappings = config.get("field_mappings", {})
    json_mappings = field_mappings.get("json")
    
    if json_mappings:
        return json_mappings
    
    csv_mappings = field_mappings.get("csv", {})
    print("Warning: No 'json' field mappings found, using 'csv' mappings as fallback")
    return csv_mappings


def create_producer(bootstrap_servers: str) -> Producer:
    """Create a Kafka producer that waits for acknowledgement by all in-sync replicas.
    
    Args:
        bootstrap_servers: Kafka bootstrap servers (e.g. 'localhost:9092').
        
    Returns:
        The Producer instance.
    """
    conf = {
        'bootstrap.servers': bootstrap_servers,
        'acks': 'all'
    }
    return Producer(conf)


def delivery_callback(err, msg):
    """Print the delivery report of a message."""
    if err:
        print(f"✗ Failed to send event: {err}", file=sys.stderr)
    else:
        print(f"✓ Sent event to {msg.topic()} partition {msg.partition()} offset {msg.offset()}")


def send_event(producer: Producer, topic: str, event: Dict[str, Any], key: str = None):
    """Send a single event to a Kafka topic as JSON; errors are printed, not raised.
    
    Args:
        producer: Producer instance.
        topic: Topic name.
        event: Event data as a dictionary.
        key: Optional message key, which determines the partition.
    """
    try:
        value = json.dumps(event).encode('utf-8')
        key_bytes = key.encode('utf-8') if key else None
        producer.produce(topic, value=value, key=key_bytes, callback=delivery_callback)
        producer.poll(0)  # Serve delivery callbacks of earlier messages.
    except Exception as e:
        print(f"✗ Failed to send event: {e}", file=sys.stderr)


def _as_source_keys(mapping: Optional[Any]) -> list:
    """Normalise a field_mappings value (str, list of str, or None) into a list of keys.

    Mirrors EventConfig.as_source_keys in siesta/model/DataModel.py: a field mapped to a list
    of columns is a composite field whose value is the combination of those columns.
    """
    if not mapping:
        return []
    return list(mapping) if isinstance(mapping, list) else [mapping]


def build_trace_id_key(event: Dict[str, Any], field_mappings: Dict[str, Any], separator: str = "::") -> Optional[str]:
    """Build the Kafka message key from the trace_id mapping, which may be composite.

    Returns None if the event contains none of the mapped columns.
    """
    keys = _as_source_keys(field_mappings.get("trace_id", "caseID"))
    values = [str(event[k]) for k in keys if k in event]
    if not values:
        return None
    return values[0] if len(values) == 1 else separator.join(values)


def generate_sample_events(field_mappings: Dict[str, Any], count: int = 10):
    """Generate sample events for testing.

    The JSON keys follow the configured field mappings, and all values are strings. A trace_id
    mapped to a list of columns produces one JSON key per component.

    Args:
        field_mappings: Mapping from Event field names to JSON field names.
        count: Number of events to generate.

    Yields:
        Event dictionaries.
    """
    activities = ["A", "B", "C", "D"]

    # The mapping keys used below are the field names of DataModel.Event.
    trace_id_fields = _as_source_keys(field_mappings.get("trace_id", "caseID"))
    activity_field = field_mappings.get("activity", "activity")
    position_field = field_mappings.get("position", "position")
    timestamp_field = field_mappings.get("start_timestamp", "Timestamp")

    for i in range(count):
        event = {}
        for idx, trace_id_field in enumerate(trace_id_fields):
            # Each component varies independently, so that a composite key visibly combines them.
            event[trace_id_field] = str(f"trace_{i % 3 + 1}") if idx == 0 else str(f"part{idx}_{i % 2}")
        if activity_field:
            event[activity_field] = str(activities[i % len(activities)])
        if position_field:
            event[position_field] = str((i % 4))  # Position in the trace, 0-based.
        if timestamp_field:
            event[timestamp_field] = datetime.now().isoformat().split('.')[0]

        yield event


def main():
    """Parse the command-line arguments and send the events."""
    import argparse
    
    parser = argparse.ArgumentParser(description='Send events to Kafka topic')
    parser.add_argument('--config', type=str,
                        help='Path to config file (optional, defaults to the default system and index configuration)')
    parser.add_argument('--bootstrap-servers', type=str,
                        help='Kafka bootstrap servers (overrides config)')
    parser.add_argument('--topic', type=str,
                        help='Kafka topic name (overrides config)')
    parser.add_argument('--count', type=int, default=10,
                        help='Number of sample events to generate (default: 10)')
    parser.add_argument('--delay', type=float, default=0.5,
                        help='Delay between events in seconds (default: 0.5)')
    parser.add_argument('--file', type=str,
                        help='JSON file with events to send (one event per line)')
    
    args = parser.parse_args()
    
    # The default configuration is used if no configuration file is specified.
    print("Loading configuration...")
    config = load_config(args.config)
    field_mappings = get_json_field_mappings(config)
    print(f"Using field mappings: {field_mappings}")
    
    # Command-line arguments take precedence over the configuration.
    bootstrap_servers = args.bootstrap_servers or config.get('kafka_bootstrap_servers', '172.17.0.1:9092')
    topic = args.topic or config.get('kafka_topic', 'log_events')
    composite_separator = config.get('composite_separator', '::')

    print(f"Connecting to Kafka at {bootstrap_servers}...")
    producer = create_producer(bootstrap_servers)

    try:
        if args.file:
            print(f"Reading events from {args.file}")
            with open(args.file, 'r') as f:
                for line_num, line in enumerate(f, 1):
                    try:
                        event = json.loads(line.strip())
                        send_event(producer, topic, event, key=build_trace_id_key(event, field_mappings, composite_separator))
                        time.sleep(args.delay)
                    except json.JSONDecodeError as e:
                        print(f"✗ Error parsing line {line_num}: {e}", file=sys.stderr)
        else:
            print(f"Generating {args.count} sample events...")
            for event in generate_sample_events(field_mappings, args.count):
                send_event(producer, topic, event, key=build_trace_id_key(event, field_mappings, composite_separator))
                time.sleep(args.delay)
        
        print(f"\n✓ Successfully sent events to topic '{topic}'")
        
    except KeyboardInterrupt:
        print("\n⚠ Interrupted by user")
    except Exception as e:
        print(f"✗ Error: {e}", file=sys.stderr)
        sys.exit(1)
    finally:
        # Wait until all outstanding messages have been delivered.
        print("Flushing remaining messages...")
        producer.flush()
        print("✓ Producer closed")


if __name__ == "__main__":
    main()
