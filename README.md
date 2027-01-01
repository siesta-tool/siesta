<p align="center">
  <img src="siesta-logo.png" alt="Siesta" width="320">
</p>

<p align="center">
  <b>Advanced, domain-agnostic log management at scale.</b>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT license"></a>
  <a href="https://hub.docker.com/r/balaktsis/siesta"><img src="https://img.shields.io/docker/v/balaktsis/siesta?sort=semver&label=docker" alt="Docker image version"></a>
  <img src="https://img.shields.io/badge/python-3.12-3776AB" alt="Python 3.12">
  <img src="https://img.shields.io/badge/Apache%20Spark-4.0.1-E25A1C" alt="Apache Spark 4.0.1">
</p>

<p align="center">
  <a href="https://siesta-tool.github.io">Documentation</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#usage">Usage</a> ·
  <a href="#use-with-ai-agents-mcp">AI agents (MCP)</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#development">Development</a>
</p>

Siesta works on any log whose events have a **trace ID**, an **activity** and a **timestamp**:
orders, support tickets, patient pathways, machine or application logs. You map your columns to
those three fields, and Siesta builds indexes that every later request reuses.

- **Index** CSV, XES or JSON files, or a Kafka stream. New events extend the existing indexes.
- **Query** for patterns with gaps, repetition, alternatives, negation and attribute conditions.
- **Mine** Declare constraints, i.e. the rules that traces follow ("every *paid* is followed by *shipped*").
- **Generate** synthetic logs, learnt from a log or from a specification of activities,
  structure and attributes, with control over their size, variants, timestamps and attributes.
- **Analyse** loops, durations, bottlenecks and deviations, compare groups of traces, and
  discover process models (BPMN, Petri net, directly-follows graph).
- **Follow** each request as a task: its pid comes at once, and its result can still be retrieved
  if the connection drops. Tasks can be listed and cancelled.

It runs on Apache Spark and S3-compatible storage, on one machine or a cluster, and is used
through a REST API, a command line, the web UI, [siesta-ui](https://github.com/siesta-tool/siesta-ui),
or by LLM agents through its [MCP server](#use-with-ai-agents-mcp).

## Quick start

### Option A: Docker image

The all-in-one image contains the API, Spark and MinIO. You only need Docker and about 5 GB of
free memory.

```bash
docker run -d --name siesta \
  -e SIESTA_API_PORT=8000 -p 8000:8000 \
  -e MINIO_ROOT_PASSWORD=change-me-please \
  -v siesta-data:/data \
  balaktsis/siesta:latest
```

For ports, memory, credentials and external Spark clusters, see the
[all-in-one image guide](siesta/dockerbase/AllInOne/README.md). Its compose file also starts the
web UI on <http://localhost:3000>.

### Option B: clone the repository

Docker Compose runs the API from your working copy, next to MinIO and Spark:

```bash
git clone https://github.com/siesta-tool/siesta.git
cd siesta
docker compose up -d siesta-api
```

To add the web UI ([siesta-ui](https://github.com/siesta-tool/siesta-ui)) on
<http://localhost:3000>, start its service too: `docker compose up -d siesta-ui`.

### Check that it is running

Startup takes about a minute. Then this returns `"status":"ok"`:

```bash
curl http://localhost:8000/health
```

Every endpoint can be tried from the browser at <http://localhost:8000/docs>.

> [!WARNING]
> The API has no authentication or TLS. Do not expose it to an untrusted network.

## Usage

This example indexes a small order log and then asks questions about it. It works with either
option above.

### 1. Index a log

```bash
cat > orders.csv <<'EOF'
order_id,event,time,channel
o1,placed,2025-01-01T09:00:00,web
o1,paid,2025-01-01T09:05:00,web
o1,shipped,2025-01-02T08:00:00,web
o2,placed,2025-01-01T10:00:00,app
o2,cancelled,2025-01-01T10:30:00,app
o3,placed,2025-01-01T11:00:00,web
o3,paid,2025-01-01T11:02:00,web
o3,packed,2025-01-01T15:00:00,web
o3,shipped,2025-01-03T09:00:00,web
EOF
```

Upload the file, then index it. The index configuration names the log and maps your columns to
Siesta's fields:

```bash
curl -X POST http://localhost:8000/indexing/upload -F log_name=orders -F log_file=@orders.csv

cat > index.json <<'EOF'
{
  "log_name": "orders",
  "field_mappings": {
    "csv": {
      "trace_id": "order_id",
      "activity": "event",
      "start_timestamp": "time",
      "attributes": ["channel"]
    }
  }
}
EOF

curl -X POST http://localhost:8000/indexing/run \
  -H "Content-Type: application/json" -d @index.json
```

To add events later, upload a file that contains only the new ones, with the same `log_name`, and
run indexing again. A run indexes every file that was uploaded since the last one, oldest first.
Uploading the same events again stores them twice; to start over, upload with
`-F clear_existing=true`, which first deletes everything stored for the log.

A JSON file is an array of events, or has one event per line.

A file is indexed completely or not at all. If indexing fails or Siesta is stopped halfway, run
indexing again: what was already stored of the file is removed first. `GET /indexing/batches` lists
the files that are waiting, and `DELETE /indexing/delete_batch` removes one that cannot be indexed.

<details>
<summary><b>Index a Kafka stream instead of a file</b></summary>

Docker Compose includes a broker, which is not started by default:

```bash
docker compose up -d --build kafka
```

Start streaming by setting `enable_streaming`. Events are JSON objects, one per message:

```bash
curl -X POST http://localhost:8000/indexing/run -H "Content-Type: application/json" -d '{
  "log_name": "orders_stream",
  "enable_streaming": true,
  "kafka_topic": "orders",
  "field_mappings": {"json": {"trace_id": "order_id", "activity": "event", "start_timestamp": "time"}}
}'

echo '{"order_id": "o1", "event": "placed", "time": "2025-01-01T09:00:00"}
{"order_id": "o1", "event": "paid", "time": "2025-01-01T09:05:00"}' |
  docker compose exec -T kafka kafka-console-producer.sh --bootstrap-server kafka:9093 --topic orders
```

Events can be queried after about half a minute. The first run also indexes the events already in
the topic (`"kafka_starting_offsets": "latest"` skips them); later runs resume where the last one
stopped, also after a crash. Containers reach the broker at `kafka:9093`, programs on the host at `localhost:9092`.

</details>

### 2. Query a pattern

Which orders were paid and then shipped without being packed in between?

```bash
curl -X POST http://localhost:8000/querying/detection \
  -H "Content-Type: application/json" \
  -d '{"log_name": "orders", "query": {"pattern": "paid !packed shipped"}}'
```

The answer is `o1`, with the positions of the matching events (counted from 0):

```json
{"code": 200, "total": 1, "support": 0.33, "detected": [{"trace_id": "o1", "positions": [1, 2], "...": "..."}]}
```

`support` is the fraction of traces that match, here 1 of 3. With `"support_threshold": 0.5`, this
pattern would return no traces.

| Pattern | Matches traces where |
|---|---|
| `placed shipped` | `shipped` comes after `placed`, with anything in between |
| `placed paid packed* shipped` | `packed` may occur any number of times, or not at all (`+` one or more, `?` at most one) |
| `placed (cancelled\|\|shipped)` | either activity follows |
| `paid !packed shipped` | `packed` does not occur between the two |
| `placed[channel="web"] shipped` | the `placed` event has that attribute value |
| `placed[position=$1] shipped[position=$1+2]` | `shipped` is exactly two positions after `placed` |

The full syntax is in the
[pattern language reference](https://siesta-tool.github.io/usage/pattern-language/).

### 3. Mine constraints

```bash
curl -X POST http://localhost:8000/mining/run \
  -H "Content-Type: application/json" \
  -d '{
    "log_name": "orders",
    "categories": ["ordered"],
    "support_threshold": 0.6,
    "confidence_threshold": 0.9
  }'
```

One of the rules it finds is `response(paid, shipped)`: every paid order is later shipped.

### 4. Analyse and model

```bash
# The two slowest transitions
curl -X POST http://localhost:8000/analyser/bottlenecks \
  -H "Content-Type: application/json" \
  -d '{"log_name": "orders", "top_k": 2}'

# A process model as an image ("model" returns the BPMN file, "html" an interactive graph)
curl -X POST http://localhost:8000/analyser/bpmn \
  -H "Content-Type: application/json" \
  -d '{"log_name": "orders", "output_format": "png"}' -o orders.png
```

### 5. Generate a synthetic log

Learn from `orders` and generate a new log, `orders_synthetic`, with 1000 traces. It is stored as
an uploaded file of the new log, here indexed at once:

```bash
curl -X POST http://localhost:8000/generation/run \
  -H "Content-Type: application/json" \
  -d '{
    "log_name": "orders_synthetic",
    "reference": {"log_name": "orders"},
    "num_traces": 1000,
    "seed": 42,
    "index": true
  }'

curl "http://localhost:8000/generation/download?log_name=orders_synthetic" -o orders_synthetic.csv
```

Without `index`, the file waits like any upload: index it with `/indexing/run` and the
`index_config` of the response. The response also reports, in `evaluation`, how close the new
traces are to the reference (divergence of activity and directly-follows frequencies, and of
trace lengths and durations, and the share of new variants).

| Setting | Choices |
|---|---|
| source | `reference`: an indexed log, or the uploaded files of one (`"source": "uploaded"`, with `field_mappings`); `sampling_ratio`, `max_traces`. Or `specification`: `activities` or `num_activities`, a `process_tree` in pm4py notation, or the `structure` of a random one |
| `engine` | `markov` (k-order Markov chain, `markov_order`), `process_tree` (Inductive Miner on the reference, or the specification, with probabilities from activity frequencies), `variants` (resampling of the reference variants) |
| size | `num_traces`, `include_reference`, `count_reference`, `num_variants` with `variant_distribution` (`model`, `uniform`, `zipf`), `num_activities`, `min_trace_length`, `max_trace_length`, Declare `constraints` |
| `timestamps` | `mode`: `empirical` (learnt per pair of activities), `range` (`min_duration`-`max_duration`), `normalized` (every trace lasts `trace_duration`), `fixed` (`step`); trace starts `arrival`, `start_time`, `end_time` |
| `attributes` | learnt per activity, or trace-level; `keep_attributes` selects them, and `attributes` overrides them (`cardinality`, `min`/`max`, ...) or adds new ones (`values`/`weights`, `cardinality`, `distribution`, `per_activity_cardinality`, `null_ratio`) |
| output | `output_format` (`csv`, `xes`, `json`), `overwrite`, `anonymize`, `seed` |

### 6. Follow and cancel requests

Almost every request runs as a task. Its pid is in the `X-Siesta-PID` header, which arrives at once;
the result follows on the same connection. The task does not need that connection: if it breaks,
the work continues and the result can be retrieved later.

```bash
# -i shows the header. Press Ctrl+C before the result arrives
curl -i -X POST http://localhost:8000/mining/run \
  -H "Content-Type: application/json" -d '{"log_name": "orders"}'

curl "http://localhost:8000/tasks/list"                     # all tasks: pid, endpoint, parameters, state
curl "http://localhost:8000/tasks/inspect?pid=<pid>"        # one of them
curl "http://localhost:8000/tasks/retrieve?pid=<pid>"       # its result; add &wait=true to wait for it
curl "http://localhost:8000/tasks/logs?pid=<pid>"           # what it has logged so far
curl -X POST "http://localhost:8000/tasks/cancel?pid=<pid>"
```

Each task has its own log: what Siesta reported while running it, also while it still runs. To
follow a task, repeat `/tasks/logs` with `since` set to the `next` of the previous answer, until
its `state` is no longer `queued` or `running`. On the command line, `tasks --logs <pid>` prints
it. In the console, and in `docker logs`, each line shows the first 8 characters of the pid of the
task that wrote it, or `-` outside any task.

Because the header is sent before the outcome is known, the HTTP status of a task's own response is
always 200. To see whether it failed, check `code` in the body or `state` in `/tasks/inspect`.

Tasks are kept in `output/tasks` and the files they produce in `output/results/<pid>/`, so they
are still there when Siesta is started again. Only the latest `task_history` finished tasks are kept;
older ones are deleted together with their files. A task that was running when Siesta stopped is listed as `interrupted`; send its request
again. Cancelling an indexing run undoes the file it was working on.

### 7. Build pipelines and watch for changes

A pipeline chains Siesta's methods. It is a graph of steps (nodes) taken from a fixed catalog:

- a log source;
- the queries, mining and analyses;
- conditions, which raise alerts;
- sinks: the run's result files, a webhook or a Kafka topic.

Every method works on the stored log, as its endpoint does. The steps feed each other in three ways:

- a result goes into a condition or a sink;
- a result fills a parameter of a later step, such as the slowest pairs of `bottlenecks` becoming the
  `activity_pairs` of `temporal_deviations`;
- a step waits for another one (`"kind": "after"`).

Steps that don't depend on each other run in parallel.

Triggers start a pipeline without a request: a schedule, new events in a log (indexed through the API
or by any other process), or another pipeline finishing. This pipeline mines the orders log, finds
rare rules with the mined constraints, and tests the slowest transitions for temporal deviations. It
posts an alert to a webhook when there are bottlenecks. It runs every hour, and when 100 new events
have been indexed:

```bash
cat > watch.json <<'EOF'
{
  "name": "Orders watch",
  "triggers": [
    {"id": "hourly", "type": "schedule", "cron": "0 * * * *"},
    {"id": "new_events", "type": "data", "log_name": "orders", "min_new_events": 100, "debounce_seconds": 60}
  ],
  "nodes": [
    {"id": "src",  "operator": "source.log", "params": {"log_name": "orders"}},
    {"id": "mine", "operator": "mining.run", "params": {"categories": ["ordered"]}},
    {"id": "rare", "operator": "analyser.rare_rules", "params": {"support_threshold": 0.05}},
    {"id": "bn",   "operator": "analyser.bottlenecks"},
    {"id": "td",   "operator": "analyser.temporal_deviations",
     "params": {"separating_key": "channel", "separating_groups": [["web"]]}},
    {"id": "slow", "operator": "condition.threshold",
     "params": {"metric": {"agg": "count", "where": [{"column": "is_bottleneck", "op": "eq", "value": true}]},
                "op": ">=", "value": 1, "severity": "warning", "message": "{value} bottleneck(s) in orders"}},
    {"id": "hook", "operator": "sink.webhook", "params": {"url": "https://example.org/hooks/siesta"}},
    {"id": "keep", "operator": "sink.result", "params": {"name": "insights"}}
  ],
  "edges": [
    {"from": "src.log", "to": "mine.log"}, {"from": "src.log", "to": "rare.log"},
    {"from": "src.log", "to": "bn.log"},   {"from": "src.log", "to": "td.log"},
    {"from": "mine.constraints", "to": "rare.constraints"},
    {"from": "bn.table", "to": "td.param:activity_pairs",
     "bind": {"as": "pairs", "columns": ["source", "target"], "order_by": "impact_score", "limit": 10}},
    {"from": "bn.table", "to": "slow.input"}, {"from": "slow.alert", "to": "hook.input"},
    {"from": "rare.table", "to": "keep.input"}, {"from": "td.table", "to": "keep.input"}
  ]
}
EOF

curl -X POST http://localhost:8000/pipelines/validate -H "Content-Type: application/json" -d @watch.json
curl -X POST http://localhost:8000/pipelines/create   -H "Content-Type: application/json" -d @watch.json
curl -X POST http://localhost:8000/pipelines/run      -H "Content-Type: application/json" -d '{"pipeline_id": "<id>"}'
```

`validate` reports each problem with the node, edge or trigger it concerns. Its `plan` groups the
steps into stages; the steps of a stage run in parallel. Only sound pipelines are accepted, for
example:

- the graph has no cycles;
- each input takes a result of the right type;
- each method gets a log;
- a bound parameter accepts the shape it gets;
- `rare.constraints` comes from a mining step of the same log.

`GET /pipelines/operators` describes every step: its inputs, outputs and parameters (as JSON Schema)
and which parameters can be bound. A visual editor can be built on it; the `ui` field of nodes and
pipelines is stored as given.

| Endpoint | Purpose |
|---|---|
| `operators`, `validate` | the catalog of steps; check a definition without storing it |
| `create`, `update`, `set_enabled`, `delete`, `list`, `inspect` | stored pipelines (`update` takes the `version` read, and refuses with 409 if the pipeline changed since) |
| `run` | run a stored pipeline (`pipeline_id`) or a definition as is (`spec`), as one task |
| `runs`, `run_status`, `output` | past runs; the state of each step, live; a step's output (`node`, `port`) |
| `alerts`, `acknowledge_alert` | alerts raised by conditions |
| `watchdog` | whether the watchdog runs, in which process, and when each trigger fires next |

A few points:

- **Mining stays incremental.** The `mining.run` step mines only the traces that changed since the
  last mining. Rules steps fed with its `constraints` read the stored constraints instead of mining
  the log again.
- **Alerts and runs.** A condition alerts when it becomes true (`"notify": "on_change"`, the default)
  or on every run (`"every_run"`). An open alert of the same step counts its `occurrences` instead of
  being repeated. Nodes after a condition's `alert` or `pass` output are skipped when it doesn't
  fire, and so are nodes after a failed node (`"on_error": "continue"` lets the other branches go
  on).
- **The watchdog** runs in one API process (never on the command line). A schedule doesn't make up
  for runs missed while Siesta was stopped. `concurrency` (`skip` or `queue`) says what happens when
  a trigger fires while the pipeline still runs.
- **Settings:** `pipelines_watchdog_enabled`, `pipeline_max_parallel_nodes`, `alert_history`,
  `watchdog_poll_seconds` and `webhook_allowed_hosts`. All of them can be changed while Siesta runs.

On the command line, `python main.py pipelines --pipelines_config watch.json` runs a definition once.

## Use with AI agents (MCP)

[siesta-mcp](https://github.com/siesta-tool/siesta-mcp) is a [Model Context Protocol](https://modelcontextprotocol.io) server
for Siesta. With it, Claude, Cursor, VS Code and other MCP clients can index logs, query
patterns, mine rules, find bottlenecks and deviations, draw process models and set up pipelines.
It is a small client of the REST API, with no Spark and no Java, so it runs anywhere next to a
running Siesta. It lives in its own repository and is released to PyPI, Docker Hub, the MCP
Registry and as a Claude Desktop extension.

```bash
# Claude Code, in a clone of this repository: .mcp.json already declares it. Elsewhere:
claude mcp add siesta -e SIESTA_URL=http://localhost:8000 -- uvx siesta-mcp

# Any client, over Streamable HTTP at http://localhost:8001/mcp
docker compose up -d siesta-api siesta-mcp
```

Then ask, for example: *"In the orders log, which orders were shipped without being packed, and
what slows the others down?"*

The agent gets about 30 tools, designed around questions rather than endpoints:

- `siesta_describe_log` lists the exact activity names and attributes.
- `siesta_detect_pattern` takes SeQL patterns.
- `siesta_find_bottlenecks` and `siesta_mine_constraints` cover performance and rules.

It also gets guides as resources (`siesta://guide`, `siesta://guide/patterns`) and workflow
prompts. Destructive tools are off unless you enable the `admin` toolset, and `--read-only`
leaves only the tools that change nothing. Long requests report progress, and they return a pid
to follow if they outlast the call. Results are kept small enough for an agent's context. See
[its README](https://github.com/siesta-tool/siesta-mcp#readme) for client setup, configuration and security.

## How requests work

Index a log once. Every other request names that log and reads its stored tables, not the
original file.

| Request | What Siesta does | Reads | Writes |
|---|---|---|---|
| `POST /indexing/upload` | Stores a file until the next indexing run | – | the file |
| `POST /indexing/run` | Maps the columns of the uploaded files, orders events within each trace, then updates the indexes | uploaded files or Kafka topic | all index tables |
| `POST /querying/detection` | Uses the pair index to discard traces that cannot match, then checks the pattern on the rest | `pairs_index` | – |
| `POST /querying/statistics` | Looks up counts and durations for each pair of activities in the pattern | `count_table` | – |
| `POST /querying/exploration` | Ranks the activities most likely to follow a pattern | `count_table`, `pairs_index` | – |
| `POST /generation/run` | Learns the profile of a reference log (or reads a specification), draws new traces, and stores them as an uploaded file of a new log | `sequence_table` or uploaded files | the file, in the new log |
| `POST /mining/run` | Mines the traces that changed since the last run and updates the stored constraints | `sequence_table`, `activity_index` | `declare_constraints/`, CSV in `output/results/<pid>/` |
| `POST /analyser/<method>` | Runs one analysis, group comparison or model discovery | `sequence_table` | result file in `output/results/<pid>/` |
| `POST /pipelines/run` | Runs the steps of a pipeline, each as its endpoint would | as its steps | outputs in `output/results/<pid>/`, alerts in `output/pipelines/` |
| `/manager/<action>` | Lists, inspects or deletes logs; runs read-only SQL on their tables | any table | – |
| `/tasks/<action>` | Lists, inspects, retrieves, reads the logs of or cancels the tasks of the other requests | `output/tasks` | – |
| `/system/<action>` | Shows the state of Siesta, and reads or changes its configuration while it runs | – | `output/system/overrides.json` |

<details>
<summary><b>All endpoints, by module</b></summary>

| Group | Endpoints |
|---|---|
| Indexing | `POST upload`, `POST run`, `GET batches`, `DELETE delete_batch` |
| Querying | `POST detection`, `POST statistics`, `POST exploration` |
| Generation | `POST run`, `GET download` |
| Mining | `POST run` |
| Analysis | `directly_follows`, `loop_detection`, `durations`, `bottlenecks`, `attribute_deviations`, `temporal_deviations` |
| Group comparison | `ngrams`, `rare_rules`, `targeted_rules` |
| Process models | `dfg_model`, `bpmn`, `petri_net` |
| Management | `GET namespaces`, `GET log_metadata`, `GET tables`, `POST query`, `DELETE delete_log`, `DELETE delete_namespace` |
| Pipelines | `GET operators`, `POST validate`, `POST create`, `PUT update`, `POST set_enabled`, `DELETE delete`, `GET list`, `GET inspect`, `POST run`, `GET runs`, `GET run_status`, `GET output`, `GET alerts`, `POST acknowledge_alert`, `GET watchdog` |
| Tasks | `GET list`, `GET inspect`, `GET retrieve`, `GET logs`, `POST cancel` |
| System | `GET config`, `GET schema`, `GET status`, `PUT update`, `DELETE reset`, `POST restart` |

</details>

## Architecture

![Siesta architecture: the API and its modules run as tasks and run Spark jobs over tables behind an abstract StorageManager](siesta-architecture.svg)

Siesta is one Python process. It serves the API, loads the modules and drives Spark, which runs
inside that process by default or on a standalone cluster. Modules reach each log's tables through
the abstract `StorageManager`. The default backend, `S3Manager`, keeps them under
`<storage_namespace>/<log_name>/` in MinIO or another S3-compatible store;
[other backends](#add-a-storage-backend) can be added.

Each request runs as a task in that process. The task manager starts it, answers with its pid at
once and stores its state and result in `output/tasks`, so the result outlives the connection and a
restart. Each task also keeps its own log there. Requests that change the same log wait for each
other; different logs are processed in parallel.

A pipeline run is one task too. Its steps call the same code as the endpoints, in parallel where
they do not depend on each other. The watchdog, a thread of the API process, starts pipelines on
their schedules, when events are indexed, or when another pipeline finishes.

The web UI, [siesta-ui](https://github.com/siesta-tool/siesta-ui), is a separate client of the API,
built against [openapi.json](openapi.json) (see [The API contract](#the-api-contract)). So is the
MCP server, [siesta-mcp](https://github.com/siesta-tool/siesta-mcp): its tests check every field it sends against that document.

The system manager ([siesta/core/systemManager.py](siesta/core/systemManager.py)) owns the system
configuration and what is built from it: the file manager, the task manager, the Spark session and
the storage manager. When a setting changes, it rebuilds only what depends on that setting. All
local files go through the file manager
([siesta/core/fileManager.py](siesta/core/fileManager.py)).

## Configuration

The **system configuration** is built from layers. Each layer overrides the ones before it:

1. the defaults in [siesta/core/config.py](siesta/core/config.py), the only place where they are defined
2. environment variables, for the settings that have one (e.g. `SPARK_DRIVER_MEMORY`)
3. the file given with `--config`, which Siesta never writes to
4. the changes made while Siesta runs, kept in `output/system/overrides.json`

```json
{
  "s3_endpoint": "http://localhost:9000",
  "s3_access_key": "minioadmin",
  "s3_secret_key": "minioadmin",
  "spark_master": "local[*]",
  "spark_driver_memory": "8g",
  "api": { "host": "0.0.0.0", "port": 8000 },
  "output_dir": "output",
  "task_history": 200,
  "max_concurrent_tasks": 16,
  "module_defaults": { "mining": { "support_threshold": 0.1 } }
}
```

`module_defaults` changes the defaults of the requests of a module (by its command-line name, or
`"*"` for all modules). A request still overrides them with the keys it sets.

| File | Used for |
|---|---|
| [config/siesta.config.json](config/siesta.config.json) | running Siesta directly on your machine |
| [config/siesta.docker.config.json](config/siesta.docker.config.json) | Docker Compose, the default there |

Each **request** has its own configuration, as in the examples above. The most used keys:

| Request | Key | Default | Meaning |
|---|---|---|---|
| all | `log_name`, `storage_namespace` | `example_log`, `siesta` | which log, in which bucket |
| indexing | `field_mappings` | – | columns for each format (`csv`, `xes`, `json`); a list such as `["order_id", "region"]` combines columns |
| upload, streaming | `clear_existing` | `false` | first delete everything stored for the log: indexes, constraints and files |
| indexing | `lookback` | `7d` | how far back new events are paired with earlier ones |
| mining | `categories` | `["*"]` | `positional`, `existential`, `ordered`, `unordered`, `negation` |
| mining | `support_threshold`, `confidence_threshold` | `0.0` | keep only constraints at or above these values (0 to 1) |
| analyser | `grouping_key` | trace ID | analyse by an attribute instead of by trace (loops, durations, bottlenecks) |
| analyser | `min_timestamp` | – | analyse only events from this ISO 8601 time on (without an offset, in Spark's time zone, local by default); supports are shares of the traces left |

Swagger (`/docs`) and the
[configuration reference](https://siesta-tool.github.io/configuration/) list every key.

### Changing the configuration while Siesta runs

When Siesta runs as a service (the API, or Docker), its settings can be changed without restarting it:

```bash
curl http://localhost:8000/system/schema           # every setting: value, default, source, what a change needs
curl -X PUT http://localhost:8000/system/update \
  -H "Content-Type: application/json" -d '{"max_concurrent_tasks": 4, "spark_executor_memory": "16g"}'
curl -X DELETE http://localhost:8000/system/reset  # back to the file's settings (?keys=... for some)
curl http://localhost:8000/system/status           # Spark, storage, tasks, settings waiting for a restart
```

What a change needs depends on the setting (`apply` in `/system/schema`):

| `apply` | Settings | What happens |
|---|---|---|
| `live` | tasks, timing, Kafka, `module_defaults` | takes effect at once |
| `storage` | `storage_type`, `s3_region` | new tasks wait until the running ones have finished, then the storage manager is created again |
| `spark` | Spark settings, S3 endpoint and keys | as for `storage`, but Spark, including its driver JVM, is started again first |
| `process` | `api`, `output_dir`, `task_dir` | saved, and applied when Siesta is restarted (listed in `pending_restart`) |

A change that needs a restart of Spark or storage waits at most `timeout` seconds (default 600) for
running tasks, and is refused while streams run. With `force=true`, it cancels the tasks and stops
the streams instead. If the new settings fail, the previous ones are restored. Secrets are masked
(`********`) when read. The whole configuration can be sent back to `/system/update` with a few
values changed: only the changed ones count.

Settings in `locked_keys` cannot be changed this way; the Docker image locks those it manages.
When `admin_token` (or the `SIESTA_ADMIN_TOKEN` variable) is set, changes need it in the
`X-Siesta-Admin-Token` header.

### Output files

Results are written to `output/results/<pid>/`, one folder per task, and deleted with the task.
`output_path` in a request only names the file. On the command line, the result is also copied to
`<output_path>_<timestamp>.<ext>`, which is never deleted.

### Running Spark on a cluster

`spark_master` decides where Spark runs:

- `local[*]` (default) or `local[N]`: inside the Siesta process, on all or N cores.
- `spark://host:7077`: on a standalone cluster. Docker Compose already starts one at
  `spark://spark-master:7077`.

For several machines, [docker-compose.distributed.yml](docker-compose.distributed.yml) deploys
the stack with Docker Swarm. The steps are at the top of that file.

## Development

### Set up

With Docker Compose, the API container runs your working copy. After a code change, restart it:

```bash
docker compose restart siesta-api
docker compose logs -f siesta-api
```

After changing a Dockerfile or a `requirements.txt`, rebuild the images, Spark first:

```bash
docker compose build spark-master && docker compose build siesta-api
```

To run Siesta without a container you need Python 3.12 and Java 17 or later. MinIO can still come
from Compose:

```bash
docker compose up -d minio
python3.12 -m venv .venv && source .venv/bin/activate
python siesta/install_dependencies.py
python main.py --config config/siesta.config.json
```

### Command line

Each module also runs as a one-off job. The module name, the same as in its URLs, comes first, and
its request file follows `--<module>_config`:

```bash
python main.py <module> --config config/siesta.config.json --<module>_config <file.json>
```

| Module | Sample file |
|---|---|
| `indexing` | [config/index.config.json](config/index.config.json) |
| `querying` | [config/query.config.json](config/query.config.json) |
| `generation` | [config/generation.config.json](config/generation.config.json) |
| `mining` | [config/mining.config.json](config/mining.config.json) |
| `analyser` | [config/analyser.config.json](config/analyser.config.json) |
| `pipelines` | a pipeline definition (see [7. Build pipelines](#7-build-pipelines-and-watch-for-changes)) |

For example, `python main.py indexing --indexing_config config/index.config.json`. The former names
(`indexer`, `executor`, `miner`, `generator`, and the options `--index_config` and `--query_config`)
still work, with a warning; so do the former names as keys of `module_defaults`.

The files take the same keys as the API requests, plus `log_path` for `indexing` and `method` for
`querying` and `analyser`. Without `log_path`, `indexing` indexes the uploaded files. The samples use the bundled log
[datasets/groundtruth.csv](datasets/groundtruth.csv): run `indexing` once, then the others in any
order. For your own log, change `log_name` in each file, and `log_path` and `field_mappings` in
the index configuration.

These runs are recorded as tasks too. `tasks` shows them, and those of the API:

```bash
python main.py tasks --config config/siesta.config.json --list      # or --inspect, --retrieve, --logs <pid>
```

`system` shows or changes the system configuration (neither `tasks` nor `system` starts Spark):

```bash
python main.py system --config config/siesta.config.json --schema   # or --show
python main.py system --config config/siesta.config.json --set max_concurrent_tasks=4 spark_executor_memory=16g
python main.py system --config config/siesta.config.json --reset    # all, or the keys given
```

It writes the overrides file. An API that is already running applies those changes when it is
restarted; use `/system/update` to change it while it runs.

Ctrl+C ends a run, which is then listed as `interrupted`. Do not change the same log from the command
line and the API at the same time.

### Run the tests

The tests run Spark inside the test process, so they need the Python environment from
[Set up](#set-up), plus MinIO on `localhost:9000`. From the repository root:

```bash
docker compose up -d minio
python tests/install_dependencies.py
python -m pytest tests
```

A full run takes about 30 minutes, most of it for the crash-recovery and cancellation tests; `-m "not slow"` skips
those. Without MinIO, the tests that need storage are skipped. The Kafka
streaming tests are skipped unless a broker runs on `localhost:9092`; to include them, start it
first with `docker compose up -d --build kafka`.

To run one file or the tests that match a name:

```bash
python -m pytest tests/test_query_detection.py
python -m pytest tests -k support
```

The tests write only to the `siesta-test` bucket and clear their own logs at the start of each run.

### Project layout

```text
main.py               entry point: API server or command line
siesta/
  api/                turns module routes into FastAPI endpoints; the API contract (contract.py, openapi.py)
  core/               configuration, system/file/task managers, Spark session, module discovery, interfaces
  model/              event, table and constraint schemas
  modules/            indexing, querying, mining, analyser, generation, pipelines, manager, tasks, system
                      each: main.py (routes, command line), config.py (request models),
                      runner.py (what a run does), and the algorithms
  storage/S3/         storage backend
  dockerbase/         Dockerfiles, including the all-in-one image
config/               sample configurations
datasets/             small sample logs
tests/                test suite
openapi.json          the published API contract (generated)
```

### Add a module

Create `siesta/modules/<name>/__init__.py` and `siesta/modules/<name>/main.py`. Siesta finds the
module at startup, with no registration. The folder name is the module's name: the prefix of its
URLs, its command-line name and its key in `module_defaults`. Here, in `siesta/modules/counting/`:

```python
from pydantic import BaseModel

from siesta.api.contract import Body
from siesta.core.interfaces import SiestaModule


class CountConfig(BaseModel):
    log_name: str = "example_log"
    storage_namespace: str = "siesta"


class CountResponse(Body):      # put it in siesta/api/contract.py: it is part of the API contract
    events: int


class Counting(SiestaModule):
    def register_routes(self):
        return {"events": ("POST", self.count_events, {"response": CountResponse})}   # POST /counting/events

    def count_events(self, request: CountConfig):
        config = self.merge_config(CountConfig, request)    # defaults < module_defaults < request
        self.require_log(config)
        return {"events": self.storage.read_sequence_table(self.load_metadata(config)).count()}

    def cli_run(self, args):
        return self.count_events(CountConfig(**self.cli_config(args)))    # --counting_config <file>
```

Requests to the module run as tasks, at the same time, on the same module object: keep the state
of a request in local variables or in a run object, not in attributes. For a quick lookup that
needs no pid, add `{"task": False}` as a third element to the route. Use `log_lock` from
[siesta/core/taskManager.py](siesta/core/taskManager.py) around code that changes a log's tables.

`self.storage`, `self.files` (local files, see [Output files](#output-files)) and `self.system_config`
always give the current ones. List extra dependencies in a `requirements.txt` in the module's folder.

New endpoints change the API contract: see [The API contract](#the-api-contract).

### The API contract

Clients such as siesta-ui and siesta-mcp are built against
[openapi.json](openapi.json), generated from the routes and the response models in
[siesta/api/contract.py](siesta/api/contract.py). It has its own semantic version, `API_VERSION`,
independent of the image version. Every response carries it in the `X-Siesta-API-Version`
header, and `/health` returns it as `api_version`. A client should refuse a server whose major
version differs from its own.

**For clients:**

- Operation ids are `<group>_<endpoint>`, e.g. `mining_run`, so generated clients get stable names.
- Endpoints that run as tasks send the task pid in `X-Siesta-PID` as soon as the request is
  accepted. By default the response stays open until the task has finished, so its status (200)
  and content type are sent before the outcome is known: a failure is reported only in the body,
  as `{"code": <400 or higher>, "message": ...}`, and keeps the content type of a file endpoint
  (CSV, PNG, HTML, model).
- Clients should therefore send `Prefer: respond-async`. A task endpoint then answers
  `202 Accepted` at once, with the pid and a `Location` header pointing at
  `/tasks/retrieve?pid=<pid>`. Request that URL with `&wait=true` to wait for the result, which
  comes with its actual status code and content type (202 while the task is still running).
- Other endpoints use HTTP status codes, with the same error body. An invalid request is
  rejected with 422 and FastAPI's `{"detail": [...]}` body before any task starts.
- Ignore response fields you do not know: adding a field is not a breaking change.
- A browser client on another origin must be listed in `cors_origins` (`SIESTA_CORS_ORIGINS`,
  comma-separated). The `X-Siesta-PID`, `X-Siesta-API-Version` and `Location` headers are then
  readable from the client.

**When you change the API:**

1. Declare the response of a new endpoint (`response`, or `media_types` for files) in its route
   options, with its model in `contract.py`.
2. Raise `API_VERSION`: major for a breaking change (an endpoint, parameter or field removed or
   renamed, a type changed, a new required request field), minor for an addition, patch for
   documentation only.
3. Regenerate the document: `python -m siesta.api.openapi`, and commit `openapi.json`.
4. Call the new endpoint in the conformance scenario of
   [tests/test_api_contract.py](tests/test_api_contract.py), which checks every real response
   against the contract and fails for any endpoint it does not call.

The [API contract workflow](.github/workflows/api-contract.yml) fails a pull request if
`openapi.json` is stale, if the contract changed without a new version, or if a breaking change
(detected with oasdiff) comes without a new major version. It also runs the latest release of
[siesta-mcp](https://github.com/siesta-tool/siesta-mcp) from PyPI against the pull request.

**Siesta releases and siesta-mcp releases.** The two projects are released separately, with their
own versions. A Siesta release affects siesta-mcp only through `API_VERSION`:

- A Siesta release with no API change, or a patch change, needs no siesta-mcp release.
- A Siesta release with a minor change needs no siesta-mcp release either. A later siesta-mcp
  release may let agents use the addition.
- A Siesta release with a major change needs a siesta-mcp release first, one that accepts the new
  major version. Until that siesta-mcp release exists, this workflow fails the Siesta pull
  request. The order of the two releases is described in
  [siesta-mcp's CONTRIBUTING.md](https://github.com/siesta-tool/siesta-mcp/blob/main/CONTRIBUTING.md#keeping-up-with-siestas-api).

### Add a storage backend

1. Implement `StorageManager` from [siesta/core/interfaces.py](siesta/core/interfaces.py) in
   `siesta/storage/<Backend>/`.
2. Add it to `_registry` in [siesta/core/storageFactory.py](siesta/core/storageFactory.py).
3. Add its table paths to `MetaData` in [siesta/model/StorageModel.py](siesta/model/StorageModel.py).
4. Set `storage_type` in the system configuration to its key.

The documentation site has longer guides for
[modules](https://siesta-tool.github.io/extending/modules/),
[storage backends](https://siesta-tool.github.io/extending/storage/) and
[contributing](https://siesta-tool.github.io/extending/contributing/).

## Research

Siesta is developed at the [Datalab](https://datalab.csd.auth.gr/), Aristotle University of
Thessaloniki. If you use it in academic work, please
[cite it](https://siesta-tool.github.io/research/citing/).

## License

[MIT](LICENSE)
