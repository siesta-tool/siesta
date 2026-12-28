"""Request model of the generation module.

A generation run produces a synthetic event log either from a **reference** log, whose
statistical profile is learnt, or from a **specification** of activities, structure and
attributes. Both modes share the controls of the size of the log (traces, variants, activities,
trace lengths), of its timestamps and of its attributes. The result is stored as an uploaded
file of a new log, which can be downloaded or indexed like any uploaded file.
"""
from typing import Any, Dict, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

# Declare templates accepted as constraints, by their number of activities. The names are those
# of the mining module.
UNARY_TEMPLATES = ("init", "end", "existence", "absence", "exactly")
BINARY_TEMPLATES = (
    "responded_existence", "response", "precedence", "succession", "alternate_response", "alternate_precedence",
    "chain_response", "chain_precedence", "chain_succession", "coexistence", "not_coexistence", "choice",
    "exclusive_choice", "not_succession", "not_chain_succession",
)


class ReferenceSource(BaseModel):
    """The log whose behaviour is learnt."""
    model_config = ConfigDict(extra="forbid")
    log_name: str = Field(..., description="Log to learn from: an indexed log, or a log whose files were only uploaded")
    storage_namespace: str = Field("siesta", description="Storage namespace of the reference log")
    source: Literal["auto", "indexed", "uploaded"] = Field(
        "auto", description="'indexed' reads the sequence table, 'uploaded' parses the uploaded files of the log "
                            "(indexed or not), 'auto' uses the sequence table if the log is indexed")
    batches: list[str] | None = Field(
        None, description="Uploaded files to read, by batch name; all files of the log if omitted ('uploaded' only)")
    field_mappings: Dict[str, Any] | None = Field(
        None, description="Mapping of the columns of the uploaded files, as in an indexing request; the defaults of "
                          "indexing if omitted ('uploaded' only)")
    composite_separator: str = Field("::", description="Separator of composite field mappings ('uploaded' only)")
    sampling_ratio: float = Field(1.0, gt=0, le=1, description="Share of the reference traces, drawn at random, "
                                                              "from which the profile is learnt")
    max_traces: int | None = Field(None, ge=1, description="Upper bound on the number of sampled reference traces")


class TreeStructure(BaseModel):
    """Probabilities of the operators of a randomly generated process tree (specification mode).

    The operator probabilities are relative weights; ``silent`` is the probability that a choice
    or a loop gets a silent (skip) branch.
    """
    model_config = ConfigDict(extra="forbid")
    sequence: float = Field(0.45, ge=0, description="Weight of sequence blocks")
    choice: float = Field(0.2, ge=0, description="Weight of exclusive choice blocks")
    parallel: float = Field(0.15, ge=0, description="Weight of parallel (interleaving) blocks")
    loop: float = Field(0.1, ge=0, description="Weight of loop blocks")
    inclusive: float = Field(0.1, ge=0, description="Weight of inclusive choice (OR) blocks")
    silent: float = Field(0.1, ge=0, le=1, description="Probability that a choice or loop can be skipped")
    loop_probability: float = Field(0.3, ge=0, lt=1, description="Probability of each repetition of a loop")

    @model_validator(mode="after")
    def _some_operator(self):
        if self.sequence + self.choice + self.parallel + self.loop + self.inclusive <= 0:
            raise ValueError("At least one operator weight must be positive.")
        return self


class Specification(BaseModel):
    """Control flow of a log generated without a reference."""
    model_config = ConfigDict(extra="forbid")
    activities: list[str] | None = Field(
        None, description="Activity names; otherwise `num_activities` names 'activity_1', 'activity_2', ...")
    process_tree: str | None = Field(
        None, description="Process tree in pm4py notation, e.g. \"->('register', X('approve', 'reject'), 'notify')\"; "
                          "a random tree over the activities if omitted")
    structure: TreeStructure = Field(default_factory=TreeStructure, description="Shape of the random process tree")


class AttributeSpec(BaseModel):
    """An attribute of the generated events.

    In specification mode, it defines an attribute. In reference mode, it overrides a learnt
    attribute of the same name (only the settings given), or adds a new one.
    """
    model_config = ConfigDict(extra="forbid")
    name: str = Field(..., description="Attribute name")
    level: Literal["event", "trace"] = Field("event", description="'trace': one value per trace, repeated on its events")
    type: Literal["categorical", "numeric"] = Field("categorical", description="Kind of values")
    values: list[str] | None = Field(None, description="Categorical values")
    weights: list[float] | None = Field(None, description="Relative frequency of each of `values`")
    cardinality: int | None = Field(
        None, ge=1, description="Number of distinct values. Without `values`, values '<name>_1', '<name>_2', ... are "
                                "generated; for a learnt attribute, its most frequent values are kept (or new ones added)")
    per_activity_cardinality: int | None = Field(
        None, ge=1, description="Event attributes: each activity uses only a random subset of this many values")
    distribution: Literal["uniform", "zipf", "normal", "lognormal"] = Field(
        "uniform", description="Distribution of the values: categorical uniform or zipf; numeric uniform, normal or "
                               "lognormal")
    skew: float = Field(1.0, gt=0, description="Exponent of the zipf distribution")
    min: float | None = Field(None, description="Numeric: lowest value (for a learnt attribute, values are rescaled)")
    max: float | None = Field(None, description="Numeric: highest value (for a learnt attribute, values are rescaled)")
    mean: float | None = Field(None, description="Numeric normal/lognormal: mean (defaults to the middle of min-max)")
    std: float | None = Field(None, gt=0, description="Numeric normal/lognormal: standard deviation")
    decimals: int = Field(2, ge=0, le=12, description="Numeric: decimal places; 0 for integers")
    activities: list[str] | None = Field(None, description="Event attributes: only events of these activities get it")
    null_ratio: float = Field(0.0, ge=0, le=1, description="Share of the events (or traces) without a value")

    @model_validator(mode="after")
    def _consistent(self):
        if self.weights is not None and (self.values is None or len(self.weights) != len(self.values)):
            raise ValueError(f"Attribute '{self.name}': `weights` needs `values` of the same length.")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError(f"Attribute '{self.name}': `min` is greater than `max`.")
        return self


class DeclareConstraint(BaseModel):
    """A Declare constraint that every generated trace satisfies (rejection sampling)."""
    model_config = ConfigDict(extra="forbid")
    template: Literal[UNARY_TEMPLATES + BINARY_TEMPLATES] = Field(..., description="Declare template, as named by the miner")
    source: str = Field(..., description="(First) activity")
    target: str | None = Field(None, description="Second activity of a binary template")
    n: int = Field(1, ge=0, description="Number of occurrences, for existence (at least), absence (fewer than) and exactly")

    @model_validator(mode="after")
    def _arity(self):
        if (self.template in BINARY_TEMPLATES) != (self.target is not None):
            raise ValueError(f"Template '{self.template}' {'needs' if self.template in BINARY_TEMPLATES else 'takes no'} target.")
        return self


class TimestampConfig(BaseModel):
    """Timestamps of the generated events."""
    model_config = ConfigDict(extra="forbid")
    mode: Literal["auto", "empirical", "range", "normalized", "fixed"] = Field(
        "auto", description="Time between consecutive events of a trace: 'empirical' as learnt per pair of activities "
                            "(reference only), 'range' within [min_duration, max_duration] (a reference's durations "
                            "are rescaled on a logarithmic scale), 'normalized' learnt or ranged, then scaled so that "
                            "each trace lasts `trace_duration`, 'fixed' always `step`. 'auto' is 'empirical' with a "
                            "reference and 'range' without")
    start_time: str | None = Field(
        None, description="ISO 8601 start of the first trace; that of the reference, or the start of today (UTC)")
    end_time: str | None = Field(None, description="ISO 8601 time by which every trace has started; trace starts are "
                                                   "spread over [start_time, end_time]")
    arrival: Literal["auto", "empirical", "uniform", "poisson"] = Field(
        "auto", description="Times between trace starts: as learnt ('empirical'), evenly spread ('uniform') or "
                            "exponential ('poisson', mean `mean_interarrival`). 'auto' is 'empirical' with a reference "
                            "and 'poisson' without")
    mean_interarrival: float = Field(3600, gt=0, description="Mean seconds between trace starts ('poisson')")
    min_duration: float = Field(60, ge=0, description="Shortest time between events, in seconds ('range')")
    max_duration: float = Field(3600, ge=0, description="Longest time between events, in seconds ('range')")
    trace_duration: float = Field(3600, gt=0, description="Duration of every trace, in seconds ('normalized')")
    step: float = Field(60, ge=0, description="Time between events, in seconds ('fixed')")

    @model_validator(mode="after")
    def _ordered(self):
        if self.min_duration > self.max_duration:
            raise ValueError("`min_duration` is greater than `max_duration`.")
        return self


class GenerationConfig(BaseModel):
    """A generation run."""
    model_config = ConfigDict(extra="forbid")
    log_name: str = Field(..., description="Name of the new log that receives the generated file")
    storage_namespace: str = Field("siesta", description="Storage namespace of the new log")
    overwrite: bool = Field(False, description="Delete the log first if it exists; otherwise an existing log is refused")
    output_format: Literal["csv", "xes", "json"] = Field("csv", description="Format of the generated file")
    index: bool = Field(False, description="Index the generated file at once; otherwise it waits like an uploaded file")
    seed: int | None = Field(None, description="Seed of the random generator, for reproducible logs")

    reference: ReferenceSource | None = Field(None, description="Learn from this log (reference mode)")
    specification: Specification | None = Field(None, description="Generate without a reference (specification mode)")

    engine: Literal["auto", "markov", "process_tree", "variants"] = Field(
        "auto", description="Control-flow model: 'markov' (k-order Markov chain of the reference), 'process_tree' "
                            "(stochastic process tree, discovered from the reference with the Inductive Miner, or "
                            "from the specification), 'variants' (resampling of the reference variants). 'auto' is "
                            "'markov' with a reference and 'process_tree' without")
    markov_order: int = Field(2, ge=1, le=6, description="Number of preceding activities a 'markov' step depends on")
    noise_threshold: float = Field(0.0, ge=0, lt=1, description="'process_tree' with a reference: share of infrequent "
                                                                "directly-follows paths ignored when discovering")

    num_traces: int = Field(1000, ge=0, le=5_000_000, description="Number of traces to generate")
    include_reference: bool = Field(False, description="Also write the sampled reference traces to the new log")
    count_reference: bool = Field(False, description="With include_reference: `num_traces` counts the reference "
                                                     "traces, so fewer new traces are generated")
    num_variants: int | None = Field(None, ge=1, description="Exact number of distinct activity sequences among the new traces")
    variant_distribution: Literal["model", "uniform", "zipf"] = Field(
        "model", description="With num_variants: frequency of each variant, as produced by the model, uniform, or zipf")
    variant_skew: float = Field(1.0, gt=0, description="Exponent of the zipf variant distribution")
    num_activities: int | None = Field(None, ge=1, description="Number of distinct activities: with a reference, only "
                                                               "its most frequent ones are kept; without, the number "
                                                               "of generated activities (default 10)")
    min_trace_length: int | None = Field(None, ge=1, description="Shortest trace, in events")
    max_trace_length: int | None = Field(None, ge=1, description="Longest trace, in events")
    constraints: list[DeclareConstraint] = Field(default_factory=list, description="Declare constraints every new trace satisfies")
    max_attempts: int = Field(100, ge=1, description="Traces drawn per accepted trace before the constraints, lengths "
                                                     "or number of variants are reported as unsatisfiable")

    timestamps: TimestampConfig = Field(default_factory=TimestampConfig, description="Timestamps of the generated events")
    attributes: list[AttributeSpec] = Field(default_factory=list, description="Attributes to define, or learnt ones to override")
    keep_attributes: list[str] | None = Field(None, description="Reference mode: learnt attributes to keep; all if omitted")
    anonymize: bool = Field(False, description="Reference mode: replace activity names and categorical attribute values "
                                               "by neutral ones")
    trace_id_prefix: str = Field("syn_", description="Prefix of the identifiers of the new traces")
    evaluate: bool = Field(True, description="Reference mode: compare the generated log with the reference")
    output_path: str | None = Field(None, description="Command line only: also copy the generated file to this prefix")

    @model_validator(mode="after")
    def _consistent(self):
        if (self.reference is None) == (self.specification is None):
            raise ValueError("Give exactly one of `reference` and `specification`.")
        if self.specification is not None and self.engine in ("markov", "variants"):
            raise ValueError(f"Engine '{self.engine}' needs a reference.")
        if self.specification is not None and self.timestamps.mode == "empirical":
            raise ValueError("Empirical timestamps need a reference.")
        if self.specification is not None and self.timestamps.arrival == "empirical":
            raise ValueError("Empirical arrivals need a reference.")
        if self.min_trace_length and self.max_trace_length and self.min_trace_length > self.max_trace_length:
            raise ValueError("`min_trace_length` is greater than `max_trace_length`.")
        if self.count_reference and not self.include_reference:
            raise ValueError("`count_reference` needs `include_reference`.")
        if self.reference is not None and (self.reference.log_name, self.reference.storage_namespace) == (
                self.log_name, self.storage_namespace):
            raise ValueError("The new log must differ from the reference log.")
        names = [a.name for a in self.attributes]
        if len(names) != len(set(names)):
            raise ValueError("Each attribute may be given once.")
        if self.trace_id_prefix == "":
            raise ValueError("`trace_id_prefix` must not be empty, so that new traces cannot clash with reference traces.")
        return self

    def resolved_engine(self) -> str:
        """Return the control-flow engine, with 'auto' resolved."""
        if self.engine != "auto":
            return self.engine
        return "markov" if self.reference is not None else "process_tree"


DEFAULT_GENERATION_CONFIG: Dict[str, Any] = GenerationConfig(
    log_name="synthetic_log", specification=Specification()).model_dump()
