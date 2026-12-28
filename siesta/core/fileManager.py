"""
Management of the local files produced by Siesta.

This module centralises every read and write of local files, such as analysis results, temporary
downloads and system configuration overrides. Data persisted to the storage backend (S3 or Delta
tables) is handled by the storage managers and is outside its scope.

Directory layout under the output directory (``output_dir``):

    results/<pid>/   Result files produced by a task. Removed when the task record is evicted.
    scratch/<pid>/   Temporary files of a task. Removed when the task terminates.
    system/          Persistent overrides of the system configuration.
    logs/            Instrumentation logs.
    pipelines/       Pipeline definitions, their state between runs, and alerts.

Task records are stored in ``task_dir``, which defaults to ``<output_dir>/tasks``.

File names supplied by callers are reduced to a sanitised base name, so that no path can resolve
outside the directories listed above.
"""
import csv
import json
import logging
import re
import shutil
import tempfile
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping

from fastapi.responses import FileResponse

logger = logging.getLogger(__name__)

UNTRACKED = "untracked"  # Folder for files created outside the context of a task.
_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")
_ID = re.compile(r"^[A-Za-z0-9_-]+$")

MEDIA_TYPES = {
    ".csv": "text/csv",
    ".json": "application/json",
    ".html": "text/html",
    ".png": "image/png",
}


def safe_name(name: str | None, default: str = "result") -> str:
    """Reduce a name to a file name that is safe to use inside a managed directory.

    Directory components are discarded and every character outside ``[A-Za-z0-9._-]`` is replaced
    by an underscore.

    Args:
        name: The requested name. May contain directory components.
        default: The name to use when nothing remains after sanitisation.

    Returns:
        The sanitised file name.
    """
    name = _UNSAFE.sub("_", Path(str(name or "")).name).strip("._")
    return name or default


def writable_dir(configured: str | Path, purpose: str) -> Path:
    """Create a directory and verify that it is writable.

    If the configured directory cannot be created or written to (for example, because it was
    created by a container running under a different user), a temporary directory is used instead
    and a warning is logged.

    Args:
        configured: The configured directory path.
        purpose: A short label for the directory, used in the log message and the temporary
            directory prefix.

    Returns:
        The absolute path of a writable directory.
    """
    path = Path(configured).absolute()
    try:
        path.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryFile(dir=path):
            return path
    except OSError as e:
        fallback = Path(tempfile.mkdtemp(prefix=f"siesta_{purpose}_"))
        logger.warning(f"Cannot write to {purpose} folder '{path}' ({e}). Using {fallback} instead, "
                       "where the next run of Siesta will not find it.")
        return fallback


class FileManager:
    """Resolves, writes and removes the local files of Siesta.

    Result and temporary files are grouped by the pid of the task that produced them, so that
    they can be removed together with the task.

    Attributes:
        root: The output directory.
        task_dir: The directory holding the task records.
        results_dir: The parent directory of the per-task result folders.
        scratch_dir: The parent directory of the per-task temporary folders.
        system_dir: The directory holding the configuration overrides file.
        logs_dir: The directory holding instrumentation logs.
        pipelines_dir: The directory holding pipeline definitions, state and alerts.
    """

    def __init__(self, output_dir: str | Path = "output", task_dir: str | Path | None = None):
        self.root = writable_dir(output_dir, "output")
        self.task_dir = writable_dir(task_dir or self.root / "tasks", "tasks")
        self.results_dir = self.root / "results"
        self.scratch_dir = self.root / "scratch"
        self.system_dir = self.root / "system"
        self.logs_dir = self.root / "logs"
        self.pipelines_dir = self.root / "pipelines"

    @classmethod
    def from_config(cls, config: Mapping[str, Any]) -> "FileManager":
        """Create a file manager from the system configuration.

        When only ``task_dir`` is configured, its parent directory is used as the output
        directory, which preserves the layout of configurations written before ``output_dir``
        was introduced.
        """
        task_dir = config.get("task_dir")
        output_dir = config.get("output_dir") or (Path(task_dir).parent if task_dir else "output")
        return cls(output_dir, task_dir)

    # ------------------------------------------------------------------
    # Path resolution
    # ------------------------------------------------------------------

    def task_folder(self, pid: str | None = None) -> Path:
        """Return the result folder of a task, creating it if necessary.

        Args:
            pid: The task id. Defaults to the task running in the current thread, or to the
                ``untracked`` folder when no task is running.
        """
        folder = self.results_dir / _folder_id(pid)
        folder.mkdir(parents=True, exist_ok=True)
        return folder

    def output_path(self, name: str | None, ext: str = "") -> Path:
        """Return the path of a result file of the current task.

        Args:
            name: The requested file name. Only its sanitised base name is used.
            ext: The file extension, including the leading dot.
        """
        return self.task_folder() / (safe_name(name) + ext)

    def temp_path(self, suffix: str = "", pid: str | None = None) -> Path:
        """Return a unique path for a temporary file of a task.

        The file is not created. It is removed together with the scratch folder of the task when
        the task terminates.

        Args:
            suffix: The file suffix, including the leading dot.
            pid: The task id. Defaults to the task running in the current thread.
        """
        folder = self.scratch_dir / _folder_id(pid)
        folder.mkdir(parents=True, exist_ok=True)
        return folder / f"{uuid.uuid4().hex}{suffix}"

    def log_path(self, name: str) -> Path:
        """Return the path of an instrumentation log file, creating the logs directory."""
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        return self.logs_dir / safe_name(name, "siesta.log")

    def pipelines_folder(self, name: str) -> Path:
        """Return a subdirectory of the pipelines directory (e.g. ``definitions``), creating it."""
        folder = self.pipelines_dir / safe_name(name, "misc")
        folder.mkdir(parents=True, exist_ok=True)
        return folder

    def overrides_path(self, configured: str | None = None) -> Path:
        """Return the path of the configuration overrides file.

        The directory is not created here; it is created when the overrides are first written.

        Args:
            configured: An explicitly configured path, which takes precedence over the default
                ``<output_dir>/system/overrides.json``.
        """
        return Path(configured).absolute() if configured else self.system_dir / "overrides.json"

    # ------------------------------------------------------------------
    # Writing
    # ------------------------------------------------------------------

    def write_csv(self, data: Any, name: str | None, columns: list[str] | None = None) -> Path:
        """Write tabular data to ``<name>.csv`` in the result folder of the current task.

        Spark DataFrames are transferred to the driver one partition at a time, so that the full
        result never has to fit in driver memory.

        Args:
            data: A Spark DataFrame, a pandas DataFrame, or an iterable of dictionaries.
            name: The file name, without extension.
            columns: The columns to write, in order. Defaults to all columns of the data.

        Returns:
            The path of the written file. An empty iterable produces an empty file.
        """
        path = self.output_path(name, ".csv")
        if hasattr(data, "toLocalIterator"):  # Spark DataFrame
            columns = columns or data.columns
            with open(path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(columns)
                for row in data.toLocalIterator(prefetchPartitions=True):
                    writer.writerow([row[c] for c in columns])
        elif hasattr(data, "to_csv"):  # pandas DataFrame
            data.to_csv(path, index=False)
        else:
            rows = list(data)
            columns = columns or _columns(rows)
            if not columns:
                path.write_text("")
                return path
            with open(path, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=columns)
                writer.writeheader()
                writer.writerows(rows)
        return path

    def write_json(self, data: Any, name: str | None) -> Path:
        """Write a JSON-serialisable object to ``<name>.json`` in the current task's folder.

        Values that are not natively serialisable are converted with ``str``.
        """
        path = self.output_path(name, ".json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, default=str)
        return path

    def write_text(self, text: str, name: str | None, ext: str) -> Path:
        """Write text to ``<name><ext>`` in the current task's folder."""
        path = self.output_path(name, ext)
        path.write_text(text, encoding="utf-8")
        return path

    def copy_in(self, source: str | Path | None, name: str | None, ext: str) -> Path | None:
        """Copy an existing file into the current task's folder.

        Args:
            source: The file to copy.
            name: The target file name, without extension.
            ext: The target file extension, including the leading dot.

        Returns:
            The path of the copy, or ``None`` if ``source`` is empty or is not a file.
        """
        if not source or not Path(source).is_file():
            return None
        path = self.output_path(name, ext)
        shutil.copyfile(source, path)
        return path

    def append_csv(self, path: Path, header: list[str], row: list[Any]) -> None:
        """Append a row to a CSV file, writing the header first if the file does not exist."""
        new_file = not path.exists()
        with open(path, "a", newline="") as f:
            writer = csv.writer(f)
            if new_file:
                writer.writerow(header)
            writer.writerow(row)

    @staticmethod
    def read_csv(path: str | Path) -> list[dict]:
        """Read a CSV file into a list of dictionaries keyed by the header row."""
        # The default field size limit (128 KiB) is too small for serialised trace lists.
        csv.field_size_limit(10_000_000)
        with open(path, newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))

    @staticmethod
    def file_response(path: str | Path, media_type: str | None = None) -> FileResponse:
        """Build an HTTP response that serves a file as an attachment.

        Args:
            path: The file to serve.
            media_type: The media type. Defaults to one inferred from the file extension.
        """
        path = Path(path)
        return FileResponse(path, media_type=media_type or MEDIA_TYPES.get(path.suffix, "application/octet-stream"),
                            filename=path.name)

    @staticmethod
    def export(path: str | Path, prefix: str) -> Path:
        """Copy a result file to a user-chosen location outside the managed directories.

        Used by the command-line interface, where the user supplies ``output_path``. The copy is
        not removed when the task is evicted.

        Args:
            path: The result file to copy.
            prefix: The destination path without extension. A timestamp and the extension of
                ``path`` are appended, as in ``<prefix>_<timestamp><ext>``.

        Returns:
            The path of the copy.
        """
        path = Path(path)
        destination = Path(f"{prefix}_{datetime.now().timestamp()}{path.suffix}")
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, destination)
        return destination

    # ------------------------------------------------------------------
    # Cleanup
    # ------------------------------------------------------------------

    def remove_scratch(self, pid: str) -> None:
        """Remove the temporary files of a task. Invalid task ids are ignored."""
        if _ID.match(pid):
            shutil.rmtree(self.scratch_dir / pid, ignore_errors=True)

    def remove_task(self, pid: str) -> None:
        """Remove the result and temporary files of a task. Invalid task ids are ignored."""
        if _ID.match(pid):
            shutil.rmtree(self.results_dir / pid, ignore_errors=True)
            shutil.rmtree(self.scratch_dir / pid, ignore_errors=True)


def _folder_id(pid: str | None) -> str:
    """Resolve the folder name for a task id.

    Args:
        pid: The task id, or ``None`` for the task running in the current thread.

    Raises:
        ValueError: If the id contains characters that are not allowed in a folder name.
    """
    if pid is None:
        # Imported lazily because siesta.core.taskManager imports this module.
        from siesta.core.taskManager import current_task
        task = current_task()
        pid = task.pid if task is not None else UNTRACKED
    if not _ID.match(pid):
        raise ValueError(f"Not a task id: {pid!r}")
    return pid


def _columns(rows: Iterable[dict]) -> list[str]:
    """Return the union of the keys of the given rows, in order of first appearance."""
    columns: dict[str, None] = {}
    for row in rows:
        columns.update(dict.fromkeys(row))
    return list(columns)


# ----------------------------------------------------------------------
# Process-wide instance, installed by siesta.core.systemManager at startup.
# ----------------------------------------------------------------------

_files: FileManager | None = None


def set_file_manager(files: FileManager) -> None:
    """Install the process-wide file manager."""
    global _files
    _files = files


def get_file_manager() -> FileManager:
    """Return the process-wide file manager.

    If none has been installed, for example when a module is used without starting Siesta, one is
    created from the current system configuration.
    """
    global _files
    if _files is None:
        from siesta.core.config import get_system_config
        _files = FileManager.from_config(get_system_config())
    return _files
