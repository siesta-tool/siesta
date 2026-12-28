"""Shared fixtures for the integration tests.

Initialises Siesta with a local Spark session, indexes small CSV datasets, and exposes the
storage manager and log metadata so that tests can read the stored tables back from S3.
Requires MinIO at localhost:9000; tests that depend on it are skipped otherwise.
"""
import pytest
import os
import socket
import logging

logging.basicConfig(level=logging.INFO)

TEST_LOG_NAME = "test_preprocess_output"
TEST_NAMESPACE = "siesta-test"


def _minio_reachable(host="localhost", port=9000, timeout=2):
    """Return whether a TCP connection to MinIO can be established."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except (OSError, ConnectionRefusedError):
        return False


def pytest_configure(config):
    """Register the custom "slow" marker."""
    config.addinivalue_line("markers", "slow: takes a minute or more; skip with -m 'not slow'")


@pytest.fixture(scope="session")
def siesta_app(tmp_path_factory):
    """Start Siesta with a local Spark session; skip if MinIO is unreachable."""
    if not _minio_reachable():
        pytest.skip("MinIO is not running at localhost:9000")

    from siesta.core.app import Siesta

    config_path = os.path.join(
        os.path.dirname(__file__), "..", "config", "siesta.config.json"
    )
    app = Siesta(config_path=config_path)
    app.config["spark_master"] = "local[*]"
    app.config["spark_driver_memory"] = "2g"
    # Use a separate output directory for results, task records and configuration overrides,
    # so that configuration overrides persisted by other Siesta runs do not apply to the tests.
    app.config["output_dir"] = str(tmp_path_factory.mktemp("output"))
    app.startup()

    # Use UTC so that timestamp handling does not depend on the local time zone.
    from siesta.core.sparkManager import get_spark_session
    get_spark_session().conf.set("spark.sql.session.timeZone", "UTC")

    yield app


@pytest.fixture(scope="session")
def preprocess_config():
    """Return the preprocess configuration for datasets/test_preprocess.csv."""
    csv_path = os.path.join(
        os.path.dirname(__file__), "..", "datasets", "test_preprocess.csv"
    )
    return {
        "log_name": TEST_LOG_NAME,
        "log_path": csv_path,
        "storage_namespace": TEST_NAMESPACE,
        "clear_existing": True,
        "enable_streaming": False,
        "lookback": "7d",
        "field_mappings": {
            "csv": {
                "activity": "activity",
                "trace_id": "trace_id",
                "position": "position",
                "start_timestamp": "timestamp",
                "attributes": ["resource", "cost"],
            }
        },
        "trace_level_fields": ["trace_id"],
        "timestamp_fields": ["start_timestamp"],
    }


@pytest.fixture(scope="session")
def preprocessed(siesta_app, preprocess_config):
    """Index datasets/test_preprocess.csv and return the storage manager, metadata and config."""
    from siesta.core.storageFactory import get_storage_manager
    from siesta.model.StorageModel import MetaData
    from siesta.modules.indexing.main import Indexing

    storage = get_storage_manager()

    preprocessor = Indexing().runner(preprocess_config)

    storage.initialize_db(preprocessor.config)

    preprocessor.begin_builders()

    metadata = MetaData(
        storage_namespace=preprocess_config["storage_namespace"],
        log_name=preprocess_config["log_name"],
        storage_type="s3",
    )

    return {"storage": storage, "metadata": metadata, "config": preprocess_config}


INCR_LOG_NAME = "test_preprocess_incr"


@pytest.fixture(scope="session")
def preprocessed_incremental(siesta_app):
    """Index two consecutive batches into a separate log for the incremental indexing tests.

    Batch 1 (test_preprocess.csv):
      t1: A -> B -> C,  t2: A -> D,  t3: B -> C -> D -> E

    Batch 2 (test_preprocess_batch2.csv):
      t1: ... -> D -> E  (extends t1),  t4: C -> A -> B  (new trace)

    Returns:
        A dictionary with the storage manager and the metadata of the log.
    """
    from siesta.core.storageFactory import get_storage_manager
    from siesta.model.StorageModel import MetaData
    from siesta.modules.indexing.main import Indexing

    storage = get_storage_manager()
    datasets_dir = os.path.join(os.path.dirname(__file__), "..", "datasets")

    base_config = {
        "log_name": INCR_LOG_NAME,
        "storage_namespace": TEST_NAMESPACE,
        "enable_streaming": False,
        "lookback": "7d",
        "field_mappings": {
            "csv": {
                "activity": "activity",
                "trace_id": "trace_id",
                "position": "position",
                "start_timestamp": "timestamp",
                "attributes": ["resource", "cost"],
            }
        },
        "trace_level_fields": ["trace_id"],
        "timestamp_fields": ["start_timestamp"],
    }

    # --- Batch 1 (existing tables cleared) ---
    b1_config = {**base_config, "clear_existing": True,
                 "log_path": os.path.join(datasets_dir, "test_preprocess.csv")}
    p1 = Indexing().runner(b1_config)
    storage.initialize_db(p1.config)
    p1.begin_builders()

    # --- Batch 2 (incremental) ---
    b2_config = {**base_config, "clear_existing": False,
                 "log_path": os.path.join(datasets_dir, "test_preprocess_batch2.csv")}
    p2 = Indexing().runner(b2_config)
    storage.initialize_db(p2.config)
    p2.begin_builders()

    metadata = MetaData(
        storage_namespace=TEST_NAMESPACE,
        log_name=INCR_LOG_NAME,
        storage_type="s3",
    )

    return {"storage": storage, "metadata": metadata}


QUERY_LOG_NAME = "test_query_detection"


@pytest.fixture(scope="session")
def query_preprocessed(siesta_app):
    """Index datasets/test.csv for the query integration tests.

    Traces (activity(resource, role)):
      trace_1: A(r1,clerk) -> B(r2,analyst) -> C(r3,system)
      trace_2: A(r1,clerk) -> C(r3,system)
      trace_3: B(r2,analyst) -> C(r3,system) -> D(r4,manager)
      trace_4: A(r1,clerk) -> D(r4,manager)

    All four attribute columns (resource, role, cost, lifecycle) are indexed.

    Returns:
        A dictionary with the storage manager, the metadata of the log and the configuration.
    """
    from siesta.core.storageFactory import get_storage_manager
    from siesta.model.StorageModel import MetaData
    from siesta.modules.indexing.main import Indexing

    csv_path = os.path.join(
        os.path.dirname(__file__), "..", "datasets", "test.csv"
    )
    config = {
        "log_name": QUERY_LOG_NAME,
        "log_path": csv_path,
        "storage_namespace": TEST_NAMESPACE,
        "clear_existing": True,
        "enable_streaming": False,
        "lookback": "7d",
        "field_mappings": {
            "csv": {
                "activity": "activity",
                "trace_id": "trace_id",
                "position": "position",
                "start_timestamp": "timestamp",
                "attributes": ["resource", "role", "cost", "lifecycle"],
            }
        },
        "trace_level_fields": ["trace_id"],
        "timestamp_fields": ["start_timestamp"],
    }

    storage = get_storage_manager()
    preprocessor = Indexing().runner(config)
    storage.initialize_db(preprocessor.config)
    preprocessor.begin_builders()

    metadata = MetaData(
        storage_namespace=TEST_NAMESPACE,
        log_name=QUERY_LOG_NAME,
        storage_type="s3",
    )
    storage.read_metadata_table(metadata)  # Loads trace_count and the other totals, as the query module does.

    return {"storage": storage, "metadata": metadata, "config": config}
