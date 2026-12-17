"""
Shared fixtures for Preprocessor integration tests.

Initializes Siesta with local Spark, runs the Preprocessor on a small
CSV dataset, and exposes the storage manager + metadata so every test
can read tables back from S3 (MinIO).
"""
import pytest
import os
import socket
import logging

logging.basicConfig(level=logging.INFO)

TEST_LOG_NAME = "test_preprocess_output"
TEST_NAMESPACE = "siesta-test"


def _minio_reachable(host="localhost", port=9000, timeout=2):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except (OSError, ConnectionRefusedError):
        return False


def pytest_configure(config):
    config.addinivalue_line("markers", "slow: takes a minute or more; skip with -m 'not slow'")


@pytest.fixture(scope="session")
def siesta_app():
    """Initialize Siesta framework with local Spark for testing."""
    if not _minio_reachable():
        pytest.skip("MinIO is not running at localhost:9000")

    from siesta.core.app import Siesta

    config_path = os.path.join(
        os.path.dirname(__file__), "..", "config", "siesta.config.json"
    )
    app = Siesta(config_path=config_path)
    app.config["spark_master"] = "local[*]"
    app.config["spark_driver_memory"] = "2g"
    app.startup()

    # Ensure consistent timestamp handling across environments
    from siesta.core.sparkManager import get_spark_session
    get_spark_session().conf.set("spark.sql.session.timeZone", "UTC")

    yield app


@pytest.fixture(scope="session")
def preprocess_config():
    """Preprocess configuration for the test dataset."""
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
    """Run the Preprocessor and return storage + metadata for verification."""
    from siesta.core.storageFactory import get_storage_manager
    from siesta.model.StorageModel import MetaData
    from siesta.modules.index.main import Indexing

    storage = get_storage_manager()

    preprocessor = Indexing()
    preprocessor.siesta_config = siesta_app.config
    preprocessor.storage = storage
    preprocessor._load_index_config(preprocess_config)
    preprocessor.storage.initialize_db(preprocessor.index_config)
    preprocessor.begin_builders(caller="cli")

    metadata = MetaData(
        storage_namespace=preprocess_config["storage_namespace"],
        log_name=preprocess_config["log_name"],
        storage_type="s3",
    )

    return {"storage": storage, "metadata": metadata, "config": preprocess_config}


INCR_LOG_NAME = "test_preprocess_incr"


@pytest.fixture(scope="session")
def preprocessed_incremental(siesta_app):
    """Run batch 1 then batch 2 on a separate log_name for incremental tests.

    Batch 1 (test_preprocess.csv):
      t1: A -> B -> C,  t2: A -> D,  t3: B -> C -> D -> E

    Batch 2 (test_preprocess_batch2.csv):
      t1: ... -> D -> E  (extend),  t4: C -> A -> B  (new trace)
    """
    from siesta.core.storageFactory import get_storage_manager
    from siesta.model.StorageModel import MetaData
    from siesta.modules.index.main import Indexing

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

    # --- Batch 1 (clean slate) ---
    b1_config = {**base_config, "clear_existing": True,
                 "log_path": os.path.join(datasets_dir, "test_preprocess.csv")}
    p1 = Indexing()
    p1.siesta_config = siesta_app.config
    p1.storage = storage
    p1._load_index_config(b1_config)
    p1.storage.initialize_db(p1.index_config)
    p1.begin_builders(caller="cli")

    # --- Batch 2 (incremental) ---
    b2_config = {**base_config, "clear_existing": False,
                 "log_path": os.path.join(datasets_dir, "test_preprocess_batch2.csv")}
    p2 = Indexing()
    p2.siesta_config = siesta_app.config
    p2.storage = storage
    p2._load_index_config(b2_config)
    p2.storage.initialize_db(p2.index_config)
    p2.begin_builders(caller="cli")

    metadata = MetaData(
        storage_namespace=TEST_NAMESPACE,
        log_name=INCR_LOG_NAME,
        storage_type="s3",
    )

    return {"storage": storage, "metadata": metadata}


QUERY_LOG_NAME = "test_query_detection"


@pytest.fixture(scope="session")
def query_preprocessed(siesta_app):
    """Preprocess datasets/test.csv for query integration tests.

    Traces
    ------
    trace_1 : A(r1,clerk) -> B(r2,analyst) -> C(r3,system)
    trace_2 : A(r1,clerk) -> C(r3,system)
    trace_3 : B(r2,analyst) -> C(r3,system) -> D(r4,manager)
    trace_4 : A(r1,clerk) -> D(r4,manager)

    All four attribute columns (resource, role, cost, lifecycle) are indexed.
    """
    from siesta.core.storageFactory import get_storage_manager
    from siesta.model.StorageModel import MetaData
    from siesta.modules.index.main import Indexing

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
    preprocessor = Indexing()
    preprocessor.siesta_config = siesta_app.config
    preprocessor.storage = storage
    preprocessor._load_index_config(config)
    preprocessor.storage.initialize_db(preprocessor.index_config)
    preprocessor.begin_builders(caller="cli")

    metadata = MetaData(
        storage_namespace=TEST_NAMESPACE,
        log_name=QUERY_LOG_NAME,
        storage_type="s3",
    )
    storage.read_metadata_table(metadata)  # loads trace_count etc., as the query module does

    return {"storage": storage, "metadata": metadata, "config": config}
