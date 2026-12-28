"""Execution of generation runs.

A run reads and samples the reference log (if any) and learns its profile, builds the
control-flow engine, draws the traces, adds timestamps and attributes, and stores the result as
an uploaded file of the new log. The file waits to be indexed like any uploaded file, unless the
run indexes it at once.
"""
import logging
import random
import time
from pathlib import Path
from typing import Any, Dict

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window

from siesta.core.sparkManager import get_spark_session
from siesta.core.taskManager import check_cancelled, log_lock, release_spark_memory
from siesta.model.StorageModel import MetaData
from siesta.modules.generation import constraints, engines, synthesis
from siesta.modules.generation.config import GenerationConfig
from siesta.modules.generation.evaluation import evaluate
from siesta.modules.generation.profile import LogProfile, fit_profile
from siesta.modules.generation.writers import EXTENSIONS, FIELD_MAPPINGS, write_log

logger = logging.getLogger(__name__)


class GenerationRun:
    """A single generation run.

    Args:
        module: The generation module, for its services (storage, files, system configuration).
        config: The merged configuration (see ``GenerationConfig``).
    """

    def __init__(self, module: Any, config: Dict[str, Any]):
        self.module = module
        self.cfg = GenerationConfig.model_validate(config)
        self.seed = self.cfg.seed if self.cfg.seed is not None else random.SystemRandom().randrange(2 ** 32)
        self.rng = np.random.default_rng(self.seed)
        self.r = random.Random(self.seed)
        self.warnings: list[str] = []
        storage_type = module.system_config["storage_type"]
        self.target = MetaData(self.cfg.storage_namespace, storage_type, self.cfg.log_name)
        self.storage_type = storage_type

    @property
    def storage(self):
        return self.module.storage

    def run(self) -> Dict[str, Any]:
        """Generate the log and store it.

        Returns:
            The response body (see ``GenerationResponse``).

        Raises:
            ValueError: If the request cannot be carried out (status 400).
        """
        started = time.time()
        self._check_target()
        cfg = self.cfg
        reference_events = None
        profile = None
        try:
            if cfg.reference is not None:
                reference_events = self._reference_events()
                profile = fit_profile(reference_events, cfg.markov_order)
                logger.info(f"Generation: learnt a profile of {profile.num_traces} traces and {len(profile.activity_counts)} activities.")
            check_cancelled()

            engine, activities, tree = self._engine(profile)
            reference_count = profile.num_traces if profile is not None and cfg.include_reference else 0
            new_count = cfg.num_traces - reference_count if cfg.count_reference else cfg.num_traces
            if new_count < 0:
                raise ValueError(f"num_traces ({cfg.num_traces}) is smaller than the {reference_count} reference traces "
                                 f"it should count.")
            satisfies = constraints.checker(cfg.constraints)
            traces = synthesis.draw_traces(engine, cfg, new_count, synthesis.acceptor(cfg, satisfies), self.r, self.warnings)
            check_cancelled()

            attributes = synthesis.attribute_models(cfg, profile, activities, self.rng, self.warnings)
            events = synthesis.build_events(traces, cfg, profile, attributes, self.rng, self.warnings)
            evaluation = evaluate(traces, events, profile, self.rng) if profile is not None and cfg.evaluate else None
            check_cancelled()

            if reference_count:
                events = pd.concat([self._reference_rows(reference_events), events], ignore_index=True)
            if cfg.anonymize and profile is not None:
                events = self._anonymize(events, attributes)
        finally:
            if reference_events is not None:
                reference_events.unpersist()
                release_spark_memory()

        numeric = {name for name, model in attributes.items() if model.kind == "numeric"}
        numeric |= {c for c in events.columns if c not in synthesis.RESERVED_COLUMNS and c not in attributes
                    and pd.api.types.is_numeric_dtype(events[c])}
        path = self.module.files.output_path(cfg.log_name, EXTENSIONS[cfg.output_format])
        write_log(events, path, cfg.output_format, numeric)
        check_cancelled()

        batch, indexed = self._store(path)
        if cfg.output_path:
            self.module.export(path, cfg.model_dump())
        return self._response(events, traces, reference_count, tree, batch, indexed, evaluation, time.time() - started)

    # ------------------------------------------------------------------
    # Steps
    # ------------------------------------------------------------------

    def _check_target(self) -> None:
        if self.cfg.log_name in self.storage.list_logs(self.cfg.storage_namespace) and not self.cfg.overwrite:
            raise ValueError(f"Log '{self.cfg.log_name}' already exists in '{self.cfg.storage_namespace}'. "
                             f"Choose another log_name, or set overwrite.")

    def _reference_events(self) -> DataFrame:
        """Read, filter and sample the reference events; the result is persisted."""
        ref = self.cfg.reference
        meta = MetaData(ref.storage_namespace, self.storage_type, ref.log_name)
        source = ref.source
        indexed = self.storage.log_exists({"log_name": ref.log_name, "storage_namespace": ref.storage_namespace})
        if source == "auto":
            source = "indexed" if indexed else "uploaded"
        if source == "indexed":
            if not indexed:
                raise ValueError(f"Log '{ref.log_name}' is not indexed in '{ref.storage_namespace}'.")
            events = self.storage.read_sequence_table(meta)
        else:
            events = self._uploaded_events(meta)
        events = events.select("trace_id", "position", "activity", "start_timestamp", "attributes") \
            .filter(F.col("trace_id").isNotNull() & F.col("activity").isNotNull())

        if self.cfg.num_activities:
            top = [r["activity"] for r in events.groupBy("activity").count()
                   .orderBy(F.desc("count"), "activity").limit(self.cfg.num_activities).collect()]
            events = _renumber(events.filter(F.col("activity").isin(top)))

        trace_ids = events.select("trace_id").distinct()
        sampled = False
        if ref.sampling_ratio < 1:
            trace_ids, sampled = trace_ids.sample(fraction=ref.sampling_ratio, seed=self.seed % (2 ** 31)), True
        if ref.max_traces:
            trace_ids, sampled = trace_ids.orderBy(F.rand(self.seed % (2 ** 31))).limit(ref.max_traces), True
        if sampled:
            events = events.join(F.broadcast(trace_ids) if ref.max_traces and ref.max_traces <= 100_000 else trace_ids,
                                 "trace_id", "left_semi")
        events = events.persist()
        if events.isEmpty():
            events.unpersist()
            raise ValueError(f"The reference log '{ref.log_name}' has no events to learn from"
                             f"{' after sampling' if sampled else ''}.")
        return events

    def _uploaded_events(self, meta: MetaData) -> DataFrame:
        """Parse the uploaded files of the reference log into one DataFrame of events."""
        from siesta.modules.indexing.config import IndexConfig
        from siesta.modules.indexing.parsers import parse_csv, parse_json, parse_xml

        ref = self.cfg.reference
        files = self.storage.list_batches(meta)
        if ref.batches is not None:
            known = {f["batch"] for f in files}
            if missing := [b for b in ref.batches if b not in known]:
                raise ValueError(f"Log '{ref.log_name}' has no uploaded files {missing}.")
            files = [f for f in files if f["batch"] in set(ref.batches)]
        if not files:
            raise ValueError(f"Log '{ref.log_name}' in '{ref.storage_namespace}' has neither an index nor uploaded files.")
        parser_config = {
            "field_mappings": ref.field_mappings or IndexConfig().field_mappings,
            "trace_level_fields": ["trace_id"],
            "timestamp_fields": ["start_timestamp"],
            "composite_separator": ref.composite_separator,
        }
        parsers = {"csv": parse_csv, "json": parse_json, "xes": parse_xml}
        spark = get_spark_session()
        frames = []
        for i, f in enumerate(files):
            extension = Path(f["batch"]).suffix.lower().lstrip(".")
            if extension not in parsers:
                raise ValueError(f"Uploaded file '{f['batch']}' has an unsupported format.")
            frames.append(parsers[extension](f["path"], spark, parser_config).withColumn("_file", F.lit(i)))
        events = frames[0]
        for frame in frames[1:]:
            events = events.unionByName(frame)
        # Positions restart in every file; number the events of each trace across all files.
        return events.withColumn("position", F.row_number().over(
            Window.partitionBy("trace_id").orderBy(F.col("start_timestamp").asc_nulls_last(), "_file", "position")) - 1
        ).drop("_file")

    def _engine(self, profile: LogProfile | None):
        """Build the control-flow engine.

        Returns:
            The engine, the activities it can produce, and the process tree (or None).
        """
        cfg = self.cfg
        engine_name = cfg.resolved_engine()
        if profile is not None:
            max_length = cfg.max_trace_length or max(3 * profile.max_length, 10)
            activities = sorted(profile.activity_counts)
            if engine_name == "markov":
                return engines.MarkovEngine.from_profile(profile, max_length), activities, None
            if engine_name == "variants":
                if not profile.variants_complete:
                    self.warnings.append(f"Only the {len(profile.variants)} most frequent of the {profile.num_variants} "
                                         f"reference variants are resampled.")
                return engines.VariantEngine(profile.variants), activities, None
            tree = engines.discover_tree(profile, cfg.noise_threshold)
            return engines.ProcessTreeEngine(tree, max_length), activities, tree

        spec = cfg.specification
        if spec.process_tree:
            tree = engines.parse_tree(spec.process_tree)
            engines.random_probabilities(tree, self.r, spec.structure.loop_probability)
            activities = sorted(set(tree.leaves()))
            if not activities:
                raise ValueError("The process tree has no activities.")
        else:
            if spec.activities:
                activities = list(dict.fromkeys(spec.activities))
                if cfg.num_activities and cfg.num_activities != len(activities):
                    raise ValueError(f"num_activities ({cfg.num_activities}) differs from the {len(activities)} activities given.")
            else:
                activities = [f"activity_{i + 1}" for i in range(cfg.num_activities or 10)]
            tree = engines.random_tree(activities, spec.structure, self.r)
        unknown = constraints.activities_of(cfg.constraints) - set(activities)
        if unknown:
            self.warnings.append(f"Constraints name activities the model cannot produce: {', '.join(sorted(unknown))}.")
        max_length = cfg.max_trace_length or max(5 * len(activities), 20)
        return engines.ProcessTreeEngine(tree, max_length), activities, tree

    def _reference_rows(self, reference_events: DataFrame) -> pd.DataFrame:
        """Return the reference events as rows of the generated log."""
        rows = reference_events.orderBy("trace_id", "position").toPandas()
        attributes = pd.DataFrame([a if a else {} for a in rows["attributes"]], index=rows.index)
        attributes = attributes.rename(columns={c: f"{c}_attr" for c in attributes.columns if c in synthesis.RESERVED_COLUMNS})
        base = pd.DataFrame({
            "trace_id": rows["trace_id"].astype(str),
            "position": rows["position"].astype("int64"),
            "activity": rows["activity"],
            "timestamp": rows["start_timestamp"].fillna(0).astype("int64"),
        })
        return pd.concat([base, attributes], axis=1)

    def _anonymize(self, events: pd.DataFrame, attributes: dict) -> pd.DataFrame:
        """Replace activities, and the values of categorical attributes, by neutral names."""
        events = events.copy()
        ranked = events["activity"].value_counts().index
        events["activity"] = events["activity"].map({a: f"activity_{i + 1}" for i, a in enumerate(ranked)})
        for name, model in attributes.items():
            if model.kind == "categorical" and name in events.columns:
                ranked = events[name].dropna().value_counts().index
                mapping = {v: f"{name}_{i + 1}" for i, v in enumerate(ranked)}
                events[name] = events[name].map(lambda v: mapping.get(v) if v is not None and v == v else None)
        return events

    def _store(self, path: Path) -> tuple[str, Dict[str, Any] | None]:
        """Store the file as an uploaded file of the new log, and index it if requested.

        Returns:
            The batch name, and the result of the indexing run (or None).
        """
        from siesta.modules.indexing.config import IndexConfig
        from siesta.modules.indexing.parsers import batch_name
        from siesta.modules.indexing.runner import IndexRun

        cfg = self.cfg
        log = {"log_name": cfg.log_name, "storage_namespace": cfg.storage_namespace}
        batch = batch_name(f"synthetic{EXTENSIONS[cfg.output_format]}")
        with log_lock(cfg.storage_namespace, cfg.log_name):
            self.storage.ensure_namespace(cfg.storage_namespace)
            if cfg.log_name in self.storage.list_logs(cfg.storage_namespace):
                if not cfg.overwrite:
                    raise ValueError(f"Log '{cfg.log_name}' was created while generating; set overwrite to replace it.")
                if not self.storage.delete_log(self.target):
                    raise RuntimeError(f"Could not delete the existing log '{cfg.log_name}'.")
            self.storage.upload_file(log, str(path), batch)
            self.storage.add_pending_batch(self.target, batch)
            if not cfg.index:
                return batch, None
            run = IndexRun(IndexConfig.model_validate({
                **log, "field_mappings": {cfg.output_format: FIELD_MAPPINGS[cfg.output_format]}}).model_dump(),
                self.storage_type)
            try:
                return batch, run.run_batches()
            except Exception as e:
                # The file stays stored and waiting, so that indexing can be retried.
                logger.exception("Generation: indexing the generated log failed.")
                return batch, {"code": 500, "message": f"Indexing: {e}"}

    def _response(self, events: pd.DataFrame, traces: list[tuple], reference_count: int, tree, batch: str,
                  indexed: Dict[str, Any] | None, evaluation: Dict[str, Any] | None, elapsed: float) -> Dict[str, Any]:
        cfg = self.cfg
        attribute_columns = [c for c in events.columns if c not in synthesis.RESERVED_COLUMNS]
        variants = events.groupby("trace_id", sort=False)["activity"].agg(tuple).nunique() if len(events) else 0
        timestamps = events["timestamp"]
        message = "Generation: Log generated and indexed." if indexed and indexed.get("code") == 200 else (
            "Generation: Log generated. Run indexing to add it to the log." if not cfg.index
            else f"Generation: Log generated, but indexing failed: {indexed.get('message') if indexed else ''}")
        return {
            "code": 200,
            "message": message,
            "log_name": cfg.log_name,
            "storage_namespace": cfg.storage_namespace,
            "batch": batch,
            "output_format": cfg.output_format,
            "engine": cfg.resolved_engine(),
            "seed": self.seed,
            "traces": int(events["trace_id"].nunique()),
            "new_traces": len(traces),
            "reference_traces": reference_count,
            "events": len(events),
            "variants": int(variants),
            "activities": int(events["activity"].nunique()),
            "attributes": {c: int(events[c].nunique(dropna=True)) for c in attribute_columns},
            "first_timestamp": synthesis.to_iso(pd.Series([timestamps.min()])).iloc[0] if len(events) else None,
            "last_timestamp": synthesis.to_iso(pd.Series([timestamps.max()])).iloc[0] if len(events) else None,
            # An anonymized log does not reveal the activities of its reference.
            "process_tree": str(tree) if tree is not None and not (cfg.anonymize and cfg.reference) else None,
            "evaluation": evaluation,
            "warnings": self.warnings,
            "indexed": bool(indexed and indexed.get("code") == 200),
            "index_result": indexed,
            "index_config": {"log_name": cfg.log_name, "storage_namespace": cfg.storage_namespace,
                             "field_mappings": {cfg.output_format: FIELD_MAPPINGS[cfg.output_format]}},
            "time": round(elapsed, 3),
        }


def _renumber(events: DataFrame) -> DataFrame:
    """Number the events of each trace consecutively from 0, keeping their order."""
    return events.withColumn("position", F.row_number().over(Window.partitionBy("trace_id").orderBy("position")) - 1)
