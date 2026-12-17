<p align="center">
  <img src="ui/siesta-tool-logo.png" alt="Siesta" width="320">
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
  <a href="#architecture">Architecture</a> ·
  <a href="#development">Development</a>
</p>

Siesta works on any log whose events have a **trace ID**, an **activity** and a **timestamp**:
orders, support tickets, patient pathways, machine or application logs. You map your columns to
those three fields, and Siesta builds indexes that every later request reuses.

- **Index** CSV, XES or JSON files, or a Kafka stream. New events extend the existing indexes.
- **Query** for patterns with gaps, repetition, alternatives, negation and attribute conditions.
- **Mine** Declare constraints, i.e. the rules that traces follow ("every *paid* is followed by *shipped*").
- **Analyse** loops, durations, bottlenecks and deviations, compare groups of traces, and
  discover process models (BPMN, Petri net, directly-follows graph).
- **Follow** each request as a task: its pid comes at once, and its result can still be retrieved
  if the connection drops. Tasks can be listed and cancelled.

It runs on Apache Spark and S3-compatible storage, on one machine or a cluster, and is used
through a REST API, a command line or a [web UI](ui/README.md).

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
[all-in-one image guide](siesta/dockerbase/AllInOne/README.md).

### Option B: clone the repository

Docker Compose runs the API from your working copy, next to MinIO and Spark:

```bash
git clone https://github.com/siesta-tool/siesta.git
cd siesta
docker compose up -d siesta-api
```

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

### 5. Follow and cancel requests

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
curl -X POST "http://localhost:8000/tasks/cancel?pid=<pid>"
```

Because the header is sent before the outcome is known, the HTTP status of a task's own response is
always 200. To see whether it failed, check `code` in the body or `state` in `/tasks/inspect`.

Tasks and their results are kept in `output/tasks`, so they are still there when Siesta is started
again. A task that was running when Siesta stopped is listed as `interrupted`; send its request
again. Cancelling an indexing run undoes the file it was working on.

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
| `POST /mining/run` | Mines the traces that changed since the last run and updates the stored constraints | `sequence_table`, `activity_index` | `declare_constraints/`, CSV in `output/` |
| `POST /analyser/<method>` | Runs one analysis, group comparison or model discovery | `sequence_table` | result file in `output/` |
| `/manager/<action>` | Lists, inspects or deletes logs; runs read-only SQL on their tables | any table | – |
| `/tasks/<action>` | Lists, inspects, retrieves or cancels the tasks of the other requests | `output/tasks` | – |

<details>
<summary><b>All <code>/indexing</code>, <code>/analyser</code>, <code>/manager</code> and <code>/tasks</code> endpoints</b></summary>

| Group | Endpoints |
|---|---|
| Indexing | `POST upload`, `POST run`, `GET batches`, `DELETE delete_batch` |
| Analysis | `directly_follows`, `loop_detection`, `durations`, `bottlenecks`, `attribute_deviations`, `temporal_deviations` |
| Group comparison | `ngrams`, `rare_rules`, `targeted_rules` |
| Process models | `dfg_model`, `bpmn`, `petri_net` |
| Management | `GET namespaces`, `GET log_metadata`, `GET tables`, `POST query`, `DELETE delete_log`, `DELETE delete_namespace` |
| Tasks | `GET list`, `GET inspect`, `GET retrieve`, `POST cancel` |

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
restart. Requests that change the same log wait for each other; different logs are processed in
parallel.

## Configuration

The **system configuration** is read once at startup. Keys you leave out use the defaults in
[siesta/core/config.py](siesta/core/config.py).

```json
{
  "s3_endpoint": "http://localhost:9000",
  "s3_access_key": "minioadmin",
  "s3_secret_key": "minioadmin",
  "spark_master": "local[*]",
  "spark_driver_memory": "8g",
  "api": { "host": "0.0.0.0", "port": 8000 },
  "task_dir": "output/tasks",
  "task_history": 200,
  "max_concurrent_tasks": 16
}
```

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

Swagger (`/docs`) and the
[configuration reference](https://siesta-tool.github.io/configuration/) list every key.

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

Each module also runs as a one-off job. The module name comes first:

```bash
python main.py <module> --config config/siesta.config.json <module option> <file.json>
```

| Module | Option | Sample file |
|---|---|---|
| `indexer` | `--index_config` | [config/index.config.json](config/index.config.json) |
| `executor` (queries) | `--query_config` | [config/query.config.json](config/query.config.json) |
| `miner` | `--mining_config` | [config/mining.config.json](config/mining.config.json) |
| `analyser` | `--analyser_config` | [config/analyser.config.json](config/analyser.config.json) |

The files take the same keys as the API requests, plus `log_path` for `indexer` and `method` for
`executor` and `analyser`. Without `log_path`, `indexer` indexes the uploaded files. The samples use the bundled log
[datasets/groundtruth.csv](datasets/groundtruth.csv): run `indexer` once, then the others in any
order. For your own log, change `log_name` in each file, and `log_path` and `field_mappings` in
the index configuration.

These runs are recorded as tasks too. `tasks` shows them, and those of the API:

```bash
python main.py tasks --config config/siesta.config.json --list      # or --inspect <pid>, --retrieve <pid>
```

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
  api/                turns module routes into FastAPI endpoints
  core/               configuration, Spark session, tasks, module discovery, interfaces
  model/              event, table and constraint schemas
  modules/            index, query, mine, analyser, manager, tasks
  storage/S3/         storage backend
  dockerbase/         Dockerfiles, including the all-in-one image
config/               sample configurations
datasets/             small sample logs
tests/                test suite
ui/                   Streamlit web UI
```

### Add a module

Create `siesta/modules/<name>/__init__.py` and `siesta/modules/<name>/main.py`. Siesta finds the
module at startup, with no registration:

```python
from siesta.core.interfaces import SiestaModule
from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData


class Counting(SiestaModule):
    name = "counter"        # command-line name
    version = "1.0.0"

    def register_routes(self):
        return {"events": ("GET", self.count_events)}   # GET /counting/events

    def count_events(self, log_name: str, storage_namespace: str = "siesta"):
        log = MetaData(storage_namespace=storage_namespace, log_name=log_name)
        return {"events": get_storage_manager().read_sequence_table(log).count()}
```

Requests to the module run as tasks, each on its own copy of the module object: attributes can hold
the state of a request, but are not shared between requests. For a quick lookup that needs no pid,
add `{"task": False}` as a third element to the route. Use `log_lock` from
[siesta/core/taskManager.py](siesta/core/taskManager.py) around code that changes a log's tables.

The URL prefix is the class name in lower case. Implement `cli_run(args)` to support the command
line, and list extra dependencies in a `requirements.txt` in the module's folder.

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
