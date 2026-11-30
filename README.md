# Git-first catalog deployment coordinator

A commit on the configured Git branch authorizes the desired state. On startup and at each polling interval, the coordinator fetches that branch, compares the declarations with live Delta metadata, plans supported changes, applies them when writes are enabled, and verifies the result. The first poll loads the branch’s current catalog. On later commits, the coordinator reads only new or edited manifest contents and detects removed declarations. Polls at the same revision reuse the validated catalog and continue checking live table metadata. The first release covers physical Delta migrations in an isolated, single-writer staging environment.

The application and its desired state live in separate repositories. The SMS demo started with two columns. Its merged example adds the nullable string field `ingest_source`. [Desired-state repository](https://github.com/amirrosami/catalogs) · [Sample catalog change](https://github.com/amirrosami/catalogs/pull/1)

## Run and test locally with Docker Compose

From the repository root, use Docker Desktop or Docker Engine with Compose v2.23.1+ (Linux containers, AMD64 or ARM64). Compose uses the locally installed `quay.io/minio/minio:latest` image. For a different local tag, set `MINIO_IMAGE=quay.io/minio/minio:<tag>` in the repository’s `.env` file. The MinIO service uses `pull_policy: never`. The coordinator needs network access to the [test catalog](https://github.com/amirrosami/catalogs) while running.

```bash
docker compose up --build -d --wait
docker compose exec -T coordinator python /opt/catalog-local/smoke.py
```

The first command starts PostgreSQL 16, MinIO, and the coordinator. The initializer creates the bucket. The coordinator reads [deploy/local/config.json](deploy/local/config.json), polls GitHub `main` every second, and applies supported migrations automatically.

The second command is a read-only check. It waits for the verified native schema in MinIO to match the demo columns on GitHub and prints the verified SHA, Delta version and columns. A fresh environment creates the current schema at version 0. An existing two-column table gains `ingest_source` in a new Delta metadata commit. Find its transaction log under `catalog-coordinator-test/staging/sms_sourcing_demo/_delta_log/` in MinIO.

| Service | Local access |
|---|---|
| Coordinator | [API docs](http://localhost:8080/docs) and [readiness](http://localhost:8080/health/ready). The demo bearer token is `local-demo-reviewer-token-for-compose`. |
| MinIO | [Console](http://localhost:9001), S3 endpoint `http://localhost:9000`. Demo login is `local-minio` / `local-minio-password`. |
| PostgreSQL | `docker compose exec postgres psql -U coordinator -d catalog`. The database is on the private Compose network. |

The published ports bind to loopback. The credentials in [compose.yaml](compose.yaml) are for this local demo. Push catalog changes to the configured remote branch, directly or through a merged PR. A commit that exists only on a feature branch is outside the configured desired state.

To upgrade an existing Compose stack, update the application checkout and run the same two commands above. Keep the PostgreSQL and MinIO volumes. The coordinator recognizes the previous local clone when its last processed commit belongs to the GitHub first-parent history. A divergent local history requires investigation.

### Follow poll and migration logs

The coordinator writes one JSON line per action to stdout. Both profiles use `INFO` by default. Follow the running coordinator and bucket initializer with:

```bash
docker compose logs -f --tail=100 coordinator local-init
```

In Kubernetes use `kubectl logs -f deployment/catalog-coordinator`. Every poll emits `poll.started` and a terminal `poll.finished` or `poll.failed` with the same `poll_id` and duration. `git.compared` shows the old and fetched SHAs and how many new revisions were found. An idle cycle finishes with `outcome="unchanged"`; `worker.scanned` reports the number of pending jobs. The poll and worker run independently, so their messages can interleave.

For a migration, follow the SHA from `job.created` to `plan.generated`, then use the job ID to find the approval, each Delta operation, and verification. `operation.started` includes the column name for `ADD_COLUMN`. `plan.generated` includes block reason codes; the jobs API has the full plan. Each operation attempt has its own ID for following retries and recovery.

## Run a read-only preview

Use Python 3.12, Git, and credentials with read/list access to the target storage. For the published SMS fixture, configure the intended S3-compatible endpoint and make the isolated test bucket available. A missing bucket or inaccessible prefix produces a blocked result.

```bash
python -m pip install -e .
catalog_repo=https://github.com/amirrosami/catalogs.git
catalog_sha=$(git ls-remote "$catalog_repo" refs/heads/main | cut -f1)
catalog-coordinator plan --repo "$catalog_repo" --branch main --sha "$catalog_sha" \
  --env staging --root s3://catalog-coordinator-test/staging --resource sms.sourcing.demo
```

The preview reads the specified revision and native Delta metadata. It reports the actual state, reasons, risk, exact operations, their before/after states, and the semantic plan digest. The service also checks durable ownership and deployment history when creating its authoritative review.

## Run the coordinator

Edit [deploy/config.json](deploy/config.json) in this repository to configure the pod. The Deployment reads the file at `/etc/catalog-coordinator/config.json` on startup. The Git repository, branch, environment, storage root, polling interval, API port, and write switch all come from this file.

| JSON property | Use |
|---|---|
| `environment` | Stable environment ID for the PostgreSQL ledger. |
| `git_remote`, `git_branch`, `git_cache` | Desired-state repository, approved branch, and writable bare Git cache. Protect the branch in your Git provider. |
| `table_root` | Permitted S3 prefix or absolute, symlink-free local directory. Each table must be a descendant. |
| `poll_seconds`, `port` | Polling interval and HTTP listener port. If you change the port in Kubernetes, update the named container port in the Deployment too. |
| `approval_mode` | `git` (default) records the approved commit SHA and plan digest automatically. Set `manual` to require a separate API review. |
| `log_level` | Application verbosity: `DEBUG`, `INFO` (default), `WARNING`, or `ERROR`. `DEBUG` includes catalog cache hits and Delta inspection calls. |
| `writes_enabled` | Both provided profiles set this to `true`. Set it to `false` for planning and inspection only. Omission defaults to `false`. |
| `database_url_file`, `reviewer_tokens_file` | Paths to the PostgreSQL connection URL and reviewer-token JSON. Relative file paths resolve from the configuration file's directory. |
| `s3` | Optional storage properties. Set `endpoint_url` and `region` for your Ceph endpoint, and `conditional_put` for the tested commit configuration. `allow_http` can enable an isolated HTTP test endpoint. An empty object uses the SDK defaults. |

**Kubernetes.** Build and publish the image, set its reference in [deploy/staging.yaml](deploy/staging.yaml), and provide the existing Secret `catalog-coordinator-staging`. Its `DATABASE_URL` key contains a SQLAlchemy URL using the `postgresql+psycopg` driver. Its `REVIEWER_TOKENS` key contains a JSON object mapping each reviewer name to a unique token of at least 24 characters. The pod mounts both as read-only files. For storage access, use the runtime identity or the Secret's optional `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` keys.

```bash
kubectl apply -k deploy/
```

Kustomize generates a ConfigMap from `deploy/config.json`. Editing the JSON and applying the directory again updates the Deployment's ConfigMap reference and rolls the pod. Restart the Deployment after rotating the mounted credentials. PostgreSQL must be reachable and its dedicated user must be able to create the ledger tables.

**Local run.** Copy the JSON, set the paths to local credential files, and start the service with:

```bash
catalog-coordinator serve --config ./config.json
```

The service validates the file before polling Git or starting a migration. The read-only preview command above can still run independently of the pod configuration.

## Inspect migrations and optional manual reviews

1. Call `GET /releases`, then `GET /releases/{id}` to find the job for a resource.
2. Call `GET /jobs/{id}`. Inspect the pinned SHA, digest, operations, prerequisites, and any block reason.
3. Git mode automatically authorizes eligible plans. In manual mode, for a job in `WAITING_APPROVAL`, send the exact environment, SHA, digest, and decision to `POST /jobs/{id}/review`. A stale decision receives HTTP 409. All operator endpoints accept `Authorization: Bearer <reviewer-token>`.
4. Follow the job until `VERIFIED`. `GET /resources/{resource}` shows both the latest work and the last verified native table ID, managed state, and Git revision.

Example review request body (substitute values from the response):

```json
{"env":"staging","sha":"<full Git SHA>","digest":"<plan digest>","approve":true}
```

### Execution and recovery

| Status | What to do |
|---|---|
| `QUEUED` | Check dependencies and earlier unresolved work for the same resource. |
| `BLOCKED` | Inspect the reason. Correct the declaration or the environmental issue. Approval applies only to supported plans. Removing a file records a retirement review. |
| `READY` | An authorized worker can execute once writes are enabled. |
| `STALE` | Preconditions changed before the first write. The next poll replans the current declaration. An operator may also submit `POST /jobs/{id}/replan` with the old environment, SHA, and digest. The previous evidence stays available. |
| `RECOVERY_REQUIRED` | Inspect attempt history, the native ID, current metadata, and Delta history. `POST /jobs/{id}/recover` can recheck a known effect. If an attempt has no proven effect, the operator may set `writer_quiescent: true` **after confirming** the previous writer has stopped. A retry also requires the exact prior state and is limited to one additional attempt. Other cases require manual investigation. |
| `SUPERSEDED` | Follow the linked replacement job. Approval for the old job is obsolete. |
| `VERIFIED` | The coordinator verified the complete managed physical state. Downstream catalog visibility and Spark promotion belong to the later operational milestone. |

Each write uses a durable attempt ID as Delta commit metadata. After a crash, the worker checks the native identity, full expected intermediate state, and matching commit marker before advancing. A base Delta version can increase from a data append without changing the metadata fingerprint. Native history must remain accessible for automatic proof. PostgreSQL advisory locks coordinate this pilot’s workers. External Delta writers require separate qualification.

## Supported catalog contract

Each regular YAML file under `catalogs/delta/` declares one `platform.example.io/v1` `DeltaTable`. Use a stable `metadata.id`, logical catalog/namespace/name, `spec.location`, and an ordered column list. Optional `metadata.dependsOn` contains resource IDs from the same revision. The loader validates duplicates, overlapping locations, missing dependencies, and cycles. Subsequent polling follows first-parent branch history. A history rewrite stops intake and requires operator investigation.

The pilot creates an empty table, appends nullable top-level primitive or decimal columns, and sets vetted Delta properties. It targets basic Delta reader/writer protocol 1/2. The allowed retention expression is `interval N days` with N from 30 to 99999. The pilot recognizes disabled Change Data Feed. Enabling CDF, changing existing types or nullability, dropping columns, moving tables, removing managed properties, and changing partitions produce blocked plans. Existing nested schemas can be inspected and compared. A requested feature outside the writable set blocks the complete plan. Unmanaged native properties are preserved.

Manifest changes can reach PostgreSQL, Git, and Delta at different times. The ledger keeps the observed Git head, enqueued head, and per-resource verified SHA separately. Each poll checks settled resources for changes in native metadata, including when the Git SHA stays the same. A blocked comparison is retried when its observed state or declaration changes. An invalid revision is recorded. The next valid revision compares against the last valid snapshot. `GET /metrics` exposes work counts and polling, queue, and verification age. Readiness and liveness are available at `/health/ready` and `/health/live`.

## Tests and component map

```bash
python -m pip install -e '.[test]'
python -m pytest -q
```

On supported Linux/Python 3.12 systems the tests can start a temporary PostgreSQL process. To use your own disposable PostgreSQL database, set `TEST_DATABASE_URL`; the suite applies its schema and uses an isolated environment ID per test. Tests use real Git repositories, Delta commits, and HTTP review handlers. The crash test exits a second process immediately after a native commit, then verifies that restart produces exactly one effect per operation.

| Module | Responsibility |
|---|---|
| `catalog.py`, `models.py` | Read immutable Git blobs, validate manifests and dependencies, and represent typed plans. |
| `planner.py`, `delta.py` | Compare desired and actual metadata, classify capability, apply native operations, and inspect commit evidence. |
| `schema.py`, `ledger.py`, `migrations/` | Persist intake, release membership, physical bindings, reviews and attempts. |
| `worker.py` | Serialize execution, recheck preconditions, verify results, and recover interrupted work. |
| `config.py`, `service.py`, `api.py`, `__main__.py` | Load pod settings, run polling and execution independently, expose the operator API, and provide the preview CLI. |
