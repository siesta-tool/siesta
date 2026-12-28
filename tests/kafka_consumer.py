#!/usr/bin/env python3
"""Command-line utility that consumes messages from a Kafka topic and prints them to stdout.

Intended for manually inspecting the events sent to Siesta in streaming mode; requires a
reachable Kafka broker. JSON messages are pretty-printed.
"""

import argparse
import json
import sys
from pathlib import Path
from typing import Dict, Any, Optional
from confluent_kafka import Consumer, KafkaError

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


def create_consumer(bootstrap_servers: str, group_id: str = "kafka-consumer-script") -> Consumer:
    """Create a Kafka consumer that starts from the earliest offset and commits automatically.
    
    Args:
        bootstrap_servers: Kafka broker address(es).
        group_id: Consumer group ID.
        
    Returns:
        The configured Kafka Consumer.
    """
    config = {
        'bootstrap.servers': bootstrap_servers,
        'group.id': group_id,
        'auto.offset.reset': 'earliest',  # Read from the beginning when the group has no committed offset.
        'enable.auto.commit': True,
    }
    
    return Consumer(config)


def consume_messages(
    topic: str,
    bootstrap_servers: str = "172.17.0.1:9092",
    group_id: str = "kafka-consumer-script",
    max_messages: int = None,
    timeout: float = 1.0
):
    """Consume messages from a Kafka topic and print them until the limit or an interrupt.
    
    Args:
        topic: Name of the topic to consume from.
        bootstrap_servers: Kafka broker address.
        group_id: Consumer group ID.
        max_messages: Maximum number of messages to consume; None for no limit.
        timeout: Poll timeout in seconds.
    """
    consumer = create_consumer(bootstrap_servers, group_id)
    
    try:
        consumer.subscribe([topic])
        print(f"Subscribed to topic: {topic}")
        print(f"Kafka broker: {bootstrap_servers}")
        print(f"Consumer group: {group_id}")
        print("-" * 60)
        
        message_count = 0
        
        while True:
            msg = consumer.poll(timeout=timeout)
            
            if msg is None:
                # No message was received within the timeout.
                if max_messages and message_count >= max_messages:
                    break
                continue
                
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"Reached end of partition {msg.partition()}")
                else:
                    print(f"Error: {msg.error()}", file=sys.stderr)
                continue
            
            try:
                value = msg.value().decode('utf-8')
                # JSON messages are pretty-printed; other messages are printed unchanged.
                try:
                    json_value = json.loads(value)
                    print(json.dumps(json_value, indent=2))
                except json.JSONDecodeError:
                    print(value)
            except Exception as e:
                print(f"Error decoding message: {e}", file=sys.stderr)
                print(f"Raw value: {msg.value()}")
            
            message_count += 1
            
            if max_messages and message_count >= max_messages:
                print(f"\n{'-' * 60}")
                print(f"Consumed {message_count} messages")
                break
                
    except KeyboardInterrupt:
        print(f"\n{'-' * 60}")
        print(f"Interrupted. Consumed {message_count} messages")
    finally:
        consumer.close()
        print("Consumer closed")


def main():
    """Parse arguments and start consuming messages."""
    parser = argparse.ArgumentParser(
        description="Consume messages from a Kafka topic",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    
    parser.add_argument(
        '--config',
        type=str,
        help='Path to config file (optional, defaults to the default system and index configuration)'
    )
    
    parser.add_argument(
        '--topic',
        type=str,
        help='Kafka topic to consume from (overrides config)'
    )
    
    parser.add_argument(
        '--bootstrap-server',
        type=str,
        help='Kafka bootstrap server address (host:port) (overrides config)'
    )
    
    parser.add_argument(
        '--group-id',
        type=str,
        default='kafka-consumer-script',
        help='Consumer group ID'
    )
    
    parser.add_argument(
        '--max-messages',
        type=int,
        default=None,
        help='Maximum number of messages to consume (unlimited if not specified)'
    )
    
    parser.add_argument(
        '--timeout',
        type=float,
        default=1.0,
        help='Poll timeout in seconds'
    )
    
    args = parser.parse_args()
    
    # The default configuration is used if no configuration file is specified.
    print("Loading configuration...")
    config = load_config(args.config)
    
    # Command-line arguments take precedence over the configuration.
    bootstrap_servers = args.bootstrap_server or config.get('kafka_bootstrap_servers', '172.17.0.1:9092')
    topic = args.topic or config.get('kafka_topic', 'log_events')
    
    print(f"Using topic: {topic}")
    print(f"Using bootstrap servers: {bootstrap_servers}")
    
    try:
        consume_messages(
            topic=topic,
            bootstrap_servers=bootstrap_servers,
            group_id=args.group_id,
            max_messages=args.max_messages,
            timeout=args.timeout
        )
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == '__main__':
    main()
