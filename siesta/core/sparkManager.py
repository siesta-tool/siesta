"""
Lifecycle management of the Spark session of the Siesta process.

``startup`` creates the session from the system configuration. ``restart`` stops the session
together with the driver JVM and creates a new one, so that driver-level settings (such as
``spark.driver.memory`` and ``spark.jars.packages``) can also be changed at runtime.

Because the session may be replaced at any time, callers should obtain it through
``get_spark_session()`` when needed rather than retain a reference to it.
"""
import logging
import os
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Any, Mapping

from pyspark import SparkContext
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

# Force PySpark to use its bundled Spark distribution rather than a system installation.
if "SPARK_HOME" in os.environ:
    del os.environ["SPARK_HOME"]

spark_session: SparkSession | None = None
_code_zip: Path | None = None

# Maven packages providing S3A filesystem support, Delta Lake and the Kafka source.
PACKAGES = ",".join([
    "org.apache.hadoop:hadoop-aws:3.4.1",
    "com.amazonaws:aws-java-sdk-bundle:1.12.540",
    "io.delta:delta-spark_2.13:4.0.0",
    "io.delta:delta-storage:4.0.0",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0",
])

# Modules that Spark accesses reflectively; they must be opened explicitly on Java 17 and later.
_ADD_OPENS = [
    "java.base/java.lang", "java.base/java.lang.invoke", "java.base/java.lang.reflect",
    "java.base/java.io", "java.base/java.net", "java.base/java.nio", "java.base/java.util",
    "java.base/java.util.concurrent", "java.base/java.util.concurrent.atomic", "java.base/sun.nio.ch",
    "java.base/sun.nio.cs", "java.base/sun.security.action", "java.base/sun.util.calendar",
    "java.security.jgss/sun.security.krb5",
]


def get_docker_bridge_ip() -> str:
    """Return the IPv4 address of the ``docker0`` bridge interface.

    Falls back to Docker's default gateway address, ``172.17.0.1``, if the interface cannot be
    inspected.
    """
    try:
        result = subprocess.run(["ip", "-4", "addr", "show", "docker0"], capture_output=True, text=True, timeout=2)
        if result.returncode == 0:
            for line in result.stdout.split('\n'):
                if 'inet ' in line:
                    return line.strip().split()[1].split('/')[0]
    except Exception:
        pass
    return "172.17.0.1"


def resolve_spark_master(config: Mapping[str, Any]) -> str:
    """Return the configured Spark master URL.

    Raises:
        ValueError: If the URL is neither a local master (``local``, ``local[N]``,
            ``local[*]``) nor a standalone cluster URL (``spark://host:port``).
    """
    master = str(config.get("spark_master") or "local[*]").strip()
    if not (master.startswith("local") or master.startswith("spark://")):
        raise ValueError(
            f"Unsupported spark_master '{master}': use local[*] (or local[N]) to run Spark "
            "in-process, or spark://host:port for a Spark standalone cluster"
        )
    return master


def get_spark_mode(config: Mapping[str, Any]) -> str:
    """Return 'local' or 'standalone', derived from the Spark master URL."""
    return "local" if resolve_spark_master(config).startswith("local") else "standalone"


def executor_address(address: str, config: Mapping[str, Any]) -> str:
    """Translate an address of the host machine into one that executors can reach.

    In standalone mode, executors run in Docker containers, where ``localhost`` refers to the
    container itself. Loopback addresses are therefore replaced with the Docker bridge address.
    In local mode, the address is returned unchanged.

    Args:
        address: A URL or ``host:port`` string.
        config: The system configuration.
    """
    if get_spark_mode(config) != "standalone" or not ("localhost" in address or "127.0.0.1" in address):
        return address
    bridge_ip = get_docker_bridge_ip()
    return address.replace("localhost", bridge_ip).replace("127.0.0.1", bridge_ip)


def _builder(config: Mapping[str, Any]) -> SparkSession.Builder:
    """Create a session builder configured from the system configuration.

    Settings whose value is ``None`` or empty are omitted, so that Spark applies its own
    defaults.
    """
    spark_mode = get_spark_mode(config)
    cores_max = config.get("spark_cores_max")
    # In local mode, Python workers run on this machine with the current interpreter. Cluster
    # executors use the interpreter installed in the Spark image.
    default_python = sys.executable if spark_mode == "local" else "/usr/bin/python3.12"
    pyspark_python = os.getenv("PYSPARK_PYTHON", default_python)
    # PySpark picks the Python worker executable from this env var (falling back to
    # `python3` on PATH), not from spark.pyspark.python, so export it explicitly.
    os.environ["PYSPARK_PYTHON"] = pyspark_python

    # Hadoop resolves the current user through the OS, which fails in containers whose user has
    # no /etc/passwd entry. The user name is therefore passed explicitly.
    hadoop_user = os.getenv("HADOOP_USER_NAME", os.getenv("SPARK_USER", "spark"))
    java_options = " ".join([f"-Duser.name={hadoop_user}"] + [f"--add-opens={m}=ALL-UNNAMED" for m in _ADD_OPENS])

    settings: dict[str, Any] = {
        "spark.driver.extraJavaOptions": java_options,
        "spark.executor.extraJavaOptions": java_options,
        "spark.driver.memory": config.get("spark_driver_memory"),
        "spark.executor.memory": config.get("spark_executor_memory"),
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.pyspark.python": pyspark_python,
        "spark.pyspark.driver.python": os.getenv("PYSPARK_DRIVER_PYTHON", pyspark_python),
        "spark.executorEnv.PYSPARK_PYTHON": pyspark_python,
        "spark.databricks.delta.optimizeWrite.enabled": "true",
        "spark.databricks.delta.autoCompact.enabled": "true",
        "spark.delta.logStore.class": "org.apache.spark.sql.delta.storage.S3SingleDriverLogStore",
        "spark.hadoop.fs.s3a.fast.upload": "true",
        "spark.hadoop.fs.s3a.multipart.size": "104857600",
        "spark.jars.packages": PACKAGES,
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.minPartitionNum": str(cores_max or 6),
        "spark.sql.execution.pyspark.udf.faulthandler.enabled": "true",
        # Optional cluster sizing; normally unset in local mode.
        "spark.executor.cores": config.get("spark_executor_cores"),
        "spark.cores.max": cores_max,
        "spark.executor.memoryOverhead": config.get("spark_executor_memory_overhead"),
        "spark.sql.shuffle.partitions": config.get("spark_shuffle_partitions"),
        "spark.default.parallelism": config.get("spark_shuffle_partitions"),
        # Driver networking, required when executors on other hosts must connect to the driver.
        "spark.driver.host": config.get("spark_driver_host"),
        "spark.driver.bindAddress": "0.0.0.0" if config.get("spark_driver_host") else None,
        "spark.driver.port": config.get("spark_driver_port"),
        "spark.blockManager.port": config.get("spark_blockmanager_port"),
        "spark.jars.ivy": os.getenv("SPARK_IVY_DIR"),
        # S3 credentials and endpoint. These are set only here; storage managers do not
        # override them.
        "spark.hadoop.fs.s3a.access.key": config.get("s3_access_key"),
        "spark.hadoop.fs.s3a.secret.key": config.get("s3_secret_key"),
        "spark.hadoop.fs.s3a.endpoint": executor_address(config["s3_endpoint"], config) if config.get("s3_endpoint") else None,
    }
    builder = SparkSession.builder.appName(config.get("spark_app_name") or "SiestaFramework") \
        .master(resolve_spark_master(config))
    for key, value in settings.items():
        if value not in (None, ""):
            builder = builder.config(key, str(value))
    return builder


def startup(config: Mapping[str, Any], code_zip: Path | None = None) -> None:
    """Create the Spark session from the system configuration.

    Args:
        config: The system configuration (see ``siesta.core.config.SystemConfig``).
        code_zip: The path at which to create the archive of the Siesta package that is shipped
            to executors. Defaults to ``/tmp/siesta_framework.zip``.

    Raises:
        RuntimeError: If the session cannot be created.
    """
    global spark_session, _code_zip
    try:
        spark_session = _builder(config).getOrCreate()
    except Exception as e:
        raise RuntimeError(f"Failed to initialize SparkSession: {e}") from e

    spark_session.sparkContext.setLogLevel("ERROR")
    conf = spark_session.sparkContext.getConf()
    logger.info(f"SparkSession initialized in {get_spark_mode(config)} mode (master: {resolve_spark_master(config)}), "
                f"S3 endpoint {conf.get('spark.hadoop.fs.s3a.endpoint', 'unset')}.")
    logger.info(
        "Spark resources: cores.max=%s, executor.cores=%s, executor.memory=%s, executor.memoryOverhead=%s, shuffle.partitions=%s",
        conf.get("spark.cores.max", "unset"), conf.get("spark.executor.cores", "unset"),
        conf.get("spark.executor.memory", "unset"), conf.get("spark.executor.memoryOverhead", "unset"),
        conf.get("spark.sql.shuffle.partitions", "unset"),
    )

    # Ship the Siesta package to the executors, so that UDFs can import it.
    _code_zip = code_zip or Path("/tmp/siesta_framework.zip")
    try:
        project_root = Path(__file__).resolve().parent.parent.parent
        with zipfile.ZipFile(_code_zip, 'w', zipfile.ZIP_DEFLATED) as zipf:
            for py_file in (project_root / "siesta").rglob("*.py"):
                zipf.write(py_file, py_file.relative_to(project_root))
        spark_session.sparkContext.addPyFile(str(_code_zip))
        logger.info(f"Shipped code to executors: {_code_zip}")
    except Exception as e:
        logger.warning(f"Failed to ship code to executors: {e}")


def restart(config: Mapping[str, Any], code_zip: Path | None = None) -> None:
    """Stop the session and the driver JVM, then start a new session with the given configuration."""
    shutdown(stop_jvm=True)
    startup(config, code_zip)


def get_spark_session() -> SparkSession:
    """Return the active Spark session.

    Raises:
        RuntimeError: If the session has not been started.
    """
    if spark_session is None:
        raise RuntimeError("SparkSession not initialized. Call startup() first.")
    return spark_session


def describe() -> dict[str, Any]:
    """Report the state of the Spark session, including its effective memory settings."""
    if spark_session is None:
        return {"running": False}
    context = spark_session.sparkContext
    conf = context.getConf()
    return {
        "running": True,
        "master": context.master,
        "application_id": context.applicationId,
        "ui_url": context.uiWebUrl,
        "version": spark_session.version,
        "driver_memory": conf.get("spark.driver.memory", None),
        "executor_memory": conf.get("spark.executor.memory", None),
        "driver_max_heap_mb": spark_session._jvm.java.lang.Runtime.getRuntime().maxMemory() // (1 << 20),
        "active_streams": [q.name for q in spark_session.streams.active],
    }


def cleanup():
    """Release cached data and Delta metadata without stopping the session.

    Frees memory while keeping the session alive for subsequent requests. This also drops
    the data that other running tasks have cached, so after completing a batch of work
    (e.g., preprocessing or mining), call taskManager.release_spark_memory() instead.
    """
    if spark_session is None:
        return
    try:
        spark_session.catalog.clearCache()
    except Exception:
        pass
    clear_delta_cache()


def clear_delta_cache():
    """Clear the cached Delta logs, so that table state is read again from storage."""
    if spark_session is None:
        return
    try:
        spark_session._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()  # type: ignore[union-attr]
    except Exception:
        pass


def shutdown(stop_jvm: bool = False):
    """Stop the Spark session and release its resources.

    Args:
        stop_jvm: Whether to also terminate the driver JVM. PySpark launches the JVM only once
            per process, so this is required for driver-level settings (e.g. driver memory) to
            take effect in the next session.
    """
    global spark_session
    if spark_session:
        cleanup()
        logger.info("Shutting down SparkSession...")
        spark_session.stop()
        spark_session = None
        logger.info("SparkSession stopped successfully.")
    if stop_jvm:
        _stop_jvm()
    if _code_zip is not None:
        _code_zip.unlink(missing_ok=True)


def _stop_jvm() -> None:
    """Terminate the driver JVM and reset the PySpark state that refers to it.

    After this call, the next session builder launches a new JVM.
    """
    gateway = SparkContext._gateway
    if gateway is None:
        return
    try:
        gateway.shutdown()
    except Exception as e:
        logger.warning(f"Could not shut down the Spark gateway: {e}")
    process = getattr(gateway, "proc", None)
    if process is not None:
        if process.stdin:
            process.stdin.close()  # The PySpark launcher exits when its stdin is closed.
        try:
            process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            process.kill()
    SparkContext._gateway = None
    SparkContext._jvm = None
    SparkSession._instantiatedSession = None
    SparkSession._activeSession = None
