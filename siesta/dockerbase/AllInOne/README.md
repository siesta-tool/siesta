# Siesta all-in-one image (`balaktsis/siesta`)

Siesta indexes, queries, mines and analyses event logs (CSV, XES, JSON) on
Apache Spark. This image runs the whole stack in **one container**:

| Process | Port variable | Internal default |
|---|---|---|
| Siesta API (FastAPI) | `SIESTA_API_PORT` | 8000 |
| Spark application UI (the API's driver) | `SIESTA_SPARK_UI_PORT` | 4040 |
| Spark master (RPC, for external workers) — `embedded` only | `SIESTA_SPARK_MASTER_PORT` | 7077 |
| Spark master web UI — `embedded` only | `SIESTA_SPARK_MASTER_UI_PORT` | 8080 |
| Spark worker web UI — `embedded` only | `SIESTA_SPARK_WORKER_UI_PORT` | 8081 |
| MinIO S3 API | `SIESTA_MINIO_PORT` | 9000 |
| MinIO web console | `SIESTA_MINIO_CONSOLE_PORT` | 9001 |

**Exposure rule:** a service whose port variable is set listens on `0.0.0.0:<port>`.
If the variable is not set, the service listens on `127.0.0.1` at its internal default
port and can only be reached from inside the container. Nothing is exposed by
default, not even the API.

All data (MinIO objects, Spark scratch space, `output/`) lives in the `/data` volume.
The Spark jars (Delta Lake, S3) are baked in, so the container needs no internet access
at runtime.

## Where Spark runs

`SIESTA_SPARK_MASTER` picks where Spark runs:

| Value | Spark processes in the container | Use it for |
|---|---|---|
| `local[*]` (default) or `local[N]` | none, Spark runs inside the API process | single host; fastest startup, least memory |
| `embedded` | a Spark master and worker | sizing executors explicitly, or adding [external workers](#external-spark-workers) |
| `spark://host:port` | none | an [external Spark cluster](#external-spark-cluster) |

In local mode, Spark uses all CPUs the container may use (`local[*]`) or N of them, and only
`SPARK_DRIVER_MEMORY` and `SPARK_SHUFFLE_PARTITIONS` apply.

## Quick start

```bash
docker run -d --name siesta \
  -e SIESTA_API_PORT=8000 -p 8000:8000 \
  -v siesta-data:/data \
  -e MINIO_ROOT_PASSWORD=change-me-please \
  balaktsis/siesta:latest
```

Startup takes about a minute (`docker logs -f siesta` shows `Uvicorn running`). Then open
`http://localhost:8000/docs`.

With the default bridge network, publish each port you set with `-p <port>:<port>`. With
`--network host`, setting the variable is enough. Note that the internal-only services
then sit on the host's loopback, so their default ports must be free there.

Example: index a CSV log, then query it:

```bash
curl -X POST http://localhost:8000/indexing/upload -F log_name=mylog -F log_file=@mylog.csv

curl -X POST http://localhost:8000/indexing/run -H 'Content-Type: application/json' \
  -d '{"log_name":"mylog","field_mappings":{"csv":{"trace_id":"trace_id","activity":"activity","start_timestamp":"timestamp"}}}'
```

## docker compose

`docker-compose.yml` and `.env.example` in this directory:

```bash
cp .env.example .env   # ports, passwords, Spark sizing
docker compose up -d
```

Besides the API, it runs the web UI ([siesta-ui](https://github.com/siesta-tool/siesta-ui)) on
<http://localhost:3000>. The UI's server calls the API over the compose network, so it needs
`SIESTA_API_PORT` set (as in `.env.example`) but no `SIESTA_CORS_ORIGINS`.

## Configuration

| Variable | Default | Description |
|---|---|---|
| `SIESTA_SPARK_MASTER` | `local[*]` | `local[*]`, `local[N]`, `embedded` or `spark://host:port`, see [Where Spark runs](#where-spark-runs). |
| `SIESTA_S3_ENDPOINT` | in-container MinIO | S3 endpoint for Siesta and its executors. Set it with an external Spark master, to an address the executors can reach. |
| `SIESTA_*_PORT` | unset | See the table above. Ports must be distinct. Master/worker port variables are ignored unless `SIESTA_SPARK_MASTER=embedded`. |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | `minioadmin` / `minioadmin` | Storage credentials, also used by Siesta (password ≥ 8 characters). **Change them.** |
| `SPARK_WORKER_CORES` | `4` | Cores the in-container Spark worker offers (`embedded`). |
| `SPARK_WORKER_MEMORY` | `8g` | Memory the worker offers to executors (`embedded`). |
| `SPARK_DAEMON_MEMORY` | `1g` | Heap of the Spark master and worker daemons (`embedded`). |
| `SPARK_DRIVER_MEMORY` | `4g` | Heap of the API's Spark driver. In local mode, all Spark work runs here. |
| `SPARK_EXECUTOR_CORES` / `SPARK_EXECUTOR_MEMORY` | `2` / `3g` | Size of each executor (`embedded` or external cluster). |
| `SPARK_EXECUTOR_MEMORY_OVERHEAD` | `512m` | Off-heap memory per executor (`embedded` or external cluster). |
| `SPARK_CORES_MAX` | unset | Cap on total cores used by Siesta (`embedded` or external cluster). |
| `SPARK_SHUFFLE_PARTITIONS` | unset | Fixed `spark.sql.shuffle.partitions` / `spark.default.parallelism`. |
| `SPARK_DRIVER_HOST` | unset | Address external executors use to reach the driver. When set, the driver binds to `0.0.0.0`. |
| `SPARK_DRIVER_PORT` / `SPARK_BLOCKMANAGER_PORT` | unset (random) | Fixed driver ports, so they can be published. |
| `SIESTA_CONFIG_OVERRIDE` | unset | Path to a mounted JSON file merged into the Siesta system config (e.g. `s3_region`, `kafka_bootstrap_servers`). `s3_access_key`, `s3_secret_key`, `api` and `spark_master` are managed by the container and ignored. |
| `SIESTA_CORS_ORIGINS` | unset | Browser origins allowed to call the API from another origin, comma-separated, e.g. `http://localhost:5173` for siesta-ui; `*` allows any. Unset, browsers on other origins are refused. |
| `SIESTA_UI_PORT` / `SIESTA_UI_IMAGE` | `3000` / `balaktsis/siesta-ui:latest` | Host port and image of the web UI service in `docker-compose.yml`. |
| `SIESTA_ADMIN_TOKEN` | unset | When set, changing the configuration through `/system/update` needs it in the `X-Siesta-Admin-Token` header. The keys managed by the container are locked there too. Changes are kept in `/data/output/system/overrides.json`. |

Rough memory need with the defaults: about 5 GB in local mode (4g driver + ~1g other); with
`embedded`, 4g driver + 8g worker + 2g daemons + ~1g other, about 15 GB.

Invalid settings (bad or clashing port, short password) stop the container at startup
with an error in the logs.

### External Spark cluster

To run Siesta's Spark work on an existing Spark standalone cluster:

```bash
docker run -d --name siesta \
  -e SIESTA_SPARK_MASTER=spark://<cluster-host>:7077 \
  -e SIESTA_API_PORT=8000 -p 8000:8000 \
  -e SIESTA_MINIO_PORT=9000 -p 9000:9000 \
  -e SIESTA_S3_ENDPOINT=http://<this-host>:9000 \
  -e SPARK_DRIVER_HOST=<this-host> \
  -e SPARK_DRIVER_PORT=7078 -e SPARK_BLOCKMANAGER_PORT=7079 -p 7078:7078 -p 7079:7079 \
  -v siesta-data:/data -e MINIO_ROOT_PASSWORD=change-me-please \
  balaktsis/siesta:latest
```

`<this-host>` is this machine's address as seen from the cluster. The executors connect back
to the driver (`SPARK_DRIVER_*`) and read and write data through `SIESTA_S3_ENDPOINT`, which can
also point to another S3 service. The workers need the same Spark 4.0.1 / Python 3.12 setup
(`/usr/bin/python3.12`); the `balaktsis/siesta-spark` image has it, see below.

### External Spark workers

To add Spark workers on other machines to the in-container master instead, set
`SIESTA_SPARK_MASTER=embedded`, publish `SIESTA_SPARK_MASTER_PORT`, and set the same
`SPARK_DRIVER_*` and S3 variables as above.

Start each worker from `balaktsis/siesta-spark` (Spark 4.0.1 with the S3, Delta and Kafka
jars, and Python 3.12 at `/usr/bin/python3.12`, published with this image):

```bash
docker run -d --name siesta-worker --network host \
  -e SPARK_WORKER_CORES=8 -e SPARK_WORKER_MEMORY=16g \
  -e SPARK_USER=spark -e PYSPARK_PYTHON=/usr/bin/python3.12 \
  balaktsis/siesta-spark:latest \
  /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker spark://<this-host>:<master port>
```

`--network host` lets the worker advertise an address the driver and the other executors can
reach; on Docker's default bridge network it would advertise an internal container address.
The same command adds workers to any external Spark standalone cluster.

For a fully multi-node deployment, `docker-compose.distributed.yml` at the repository root
is usually simpler.

## Notes

- There is no TLS and no API authentication. Expose only what you need, and put a reverse
  proxy in front for anything public.
- Back up your data by backing up the `/data` volume.

## Build (maintainers)

The image is published for `linux/amd64` and `linux/arm64` (Apple Silicon, ARM servers), on
Docker Hub (`balaktsis/siesta`) and on GitHub Packages (`ghcr.io/siesta-tool/siesta`).

### Releasing

Releases are published by the [`Docker image`](../../../.github/workflows/docker-image.yml)
workflow whenever the `package` branch moves:

1. On `main`, bump [`VERSION`](VERSION) (e.g. `4.0.0` → `4.0.1`).
2. Merge `main` into `package` and push.

Each architecture is built on its own native runner and checked with
[`smoke-test.sh`](smoke-test.sh) (index and query a sample log) before anything is pushed.
The workflow then tags the image as `<VERSION>` and `latest` on both registries. It refuses
to run if `<VERSION>` is already published, so a forgotten bump never overwrites a release.
The same run publishes the images the repository's `docker-compose.yml` pulls,
`balaktsis/siesta-spark` and `balaktsis/siesta-api` (Docker Hub only), with the same tags.

### Building by hand

Pushing needs `docker login` for Docker Hub, and for ghcr.io a token with `write:packages`
(`gh auth token | docker login ghcr.io -u <github-user> --password-stdin`).

```bash
# Once per boot, to build the non-native architecture under emulation
docker run --privileged --rm tonistiigi/binfmt --install arm64

siesta/dockerbase/AllInOne/build.sh                      # build both, load locally
PLATFORMS=linux/amd64 siesta/dockerbase/AllInOne/build.sh   # quick single-arch build
siesta/dockerbase/AllInOne/smoke-test.sh balaktsis/siesta:latest   # end-to-end check

# Release: push `latest` plus a version tag to both registries
siesta/dockerbase/AllInOne/build.sh --push \
  balaktsis/siesta:latest balaktsis/siesta:<version> \
  ghcr.io/siesta-tool/siesta:latest ghcr.io/siesta-tool/siesta:<version>
```

`build.sh` runs `docker buildx bake` with [`docker-bake.hcl`](docker-bake.hcl). It builds the
Spark base from `siesta/dockerbase/Spark/Spark.dockerfile` in the same run and never pulls it:
the Docker Hub image `siesta/spark` is unrelated and broken. Loading a multi-architecture image
locally (no `--push`) needs Docker's containerd image store. The emulated half of the build is
slow, so expect a long first build. MinIO comes from `chainguard/minio:latest` (override with
`MINIO_IMAGE`). The image contains `siesta/` and `main.py`, but not `config/`.
