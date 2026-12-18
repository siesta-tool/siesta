"""Selection and process-wide registration of the storage manager.

``StorageManagerFactory`` maps the ``storage_type`` of the system configuration to a
``StorageManager`` implementation; the instance in use is held in a module-level variable.
"""
from typing import Dict, Any, Optional
from siesta.core.interfaces import StorageManager
from siesta.storage.S3.S3Manager import S3Manager
import logging
logger = logging.getLogger(__name__)


# The storage manager in use, set by the system manager at startup and on reconfiguration.
_storage_manager: Optional[StorageManager] = None

def get_storage_manager() -> StorageManager:
    """Return the storage manager in use.

    Raises:
        RuntimeError: If no storage manager has been set.
    """
    if _storage_manager is None:
        raise RuntimeError("StorageManager not initialized. Call startup() first.")
    return _storage_manager


def set_storage_manager(manager: StorageManager) -> None:
    """Replace the storage manager in use.

    Args:
        manager: The new storage manager.
    """
    global _storage_manager
    _storage_manager = manager


class StorageManagerFactory:
    """Registry of storage manager implementations, keyed by storage type.

    The storage backend is selected from the configuration at runtime, so that further
    backends can be added through registration without changes to the callers.
    """
    
    _registry: Dict[str, type] = {
        "s3": S3Manager,
        # Further implementations are registered here as they become available.
        # "cassandra": CassandraManager,
        # "postgres": PostgresManager,
    }
    
    @classmethod
    def register_storage_manager(cls, name: str, manager_class: type) -> None:
        """Register a storage manager implementation under a storage type.

        Args:
            name: The storage type (case-insensitive), e.g. ``"s3"``.
            manager_class: A subclass of ``StorageManager``.

        Raises:
            TypeError: If ``manager_class`` is not a subclass of ``StorageManager``.
        """
        if not issubclass(manager_class, StorageManager):
            raise TypeError(f"{manager_class} must be a subclass of StorageManager")
        cls._registry[name.lower()] = manager_class
        logger.info(f"Registered storage manager: {name} -> {manager_class.__name__}")
    
    @classmethod
    def create_storage_manager(cls, config: Dict[str, Any]) -> StorageManager:
        """Instantiate the storage manager registered for the configured storage type.

        Args:
            config: The system configuration. ``storage_type`` (case-insensitive) selects the
                implementation and defaults to ``"s3"``.

        Returns:
            A new instance of the selected implementation.

        Raises:
            ValueError: If ``storage_type`` is empty or not registered.
            RuntimeError: If the implementation fails to initialise.
        """
        try:
            storage_type = config.get("storage_type", "s3").lower()
            
            if not storage_type:
                raise ValueError(
                    "Configuration must specify 'storage_type'. "
                    f"Available options: {', '.join(cls._registry.keys())}"
                )
            
            manager_class = cls._registry.get(storage_type)
            
            if manager_class is None:
                raise ValueError(
                    f"Unknown storage type: '{storage_type}'. "
                    f"Available options: {', '.join(cls._registry.keys())}"
                )
            
            logger.info(f"Creating storage manager: {storage_type} ({manager_class.name} v{manager_class.version})")
            return manager_class()
            
        except (ValueError, RuntimeError) as e:
            logger.error(f"Error initializing storage manager: {e}")
            logger.error(f"Available storage types: {', '.join(cls.get_available_storage_types())}")
            raise
    
    @classmethod
    def get_available_storage_types(cls) -> list[str]:
        """Return the registered storage types."""
        return list(cls._registry.keys())
