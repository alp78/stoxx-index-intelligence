# STOXX Index Intelligence

STOXX Index Intelligence is a data platform on Google Cloud that tracks three equity indices:

- Euro STOXX 50
- STOXX Asia/Pacific 50
- STOXX USA 50

A Python pipeline fetches market data with [yfinance](https://github.com/ranaroussi/yfinance), transforms it in a SQL Server database with three medallion layers and computes scores. Apache Airflow schedules the pipeline. A Blazor dashboard in C# displays the results.

The pipeline and the dashboard are built as Docker images, pushed to Artifact Registry and deployed to Cloud Run by GitHub Actions. `docker-compose` runs the full stack locally, with a SQL Server instance for development. Terraform provisions the infrastructure, and Datadog collects metrics, logs and traces.

---

## Architecture

The platform has four main subsystems.

**Ingestion and transformation**

- Python 3.12, pandas and pyodbc
- Fetches market data, loads it into SQL Server and computes scores

**Orchestration**

- Apache Airflow on a Compute Engine VM
- Schedules and triggers the pipeline runs

**Database**

- SQL Server 2022 on a Compute Engine VM
- Stores raw, cleaned and analytics-ready data

**Dashboard**

- Blazor Server (.NET 9) in C#
- Displays the data, with updates through SignalR

The supporting infrastructure has four parts:

- **Cloud:** Google Cloud, region `europe-west1`
- **Infrastructure as code:** Terraform
- **Deployment:** GitHub Actions, which builds the Docker images and deploys them to Cloud Run
- **Observability:** Datadog Agent 7 and `ddtrace`

---

## Data pipeline

### Transform & deliver

![Data Transform Pipeline](docs/diagrams/transform.jpg)

Data flows through a medallion architecture with three layers.

**Bronze**

- Raw data is stored exactly as fetched: prices, company metadata, valuation signals, quarterly fundamentals and pulse snapshots.
- If a later step fails, the data is replayed from this layer.

**Silver**

- Prices are gap-filled against the exchange trading calendars.
- Company dimensions are tracked with SCD Type 2, which preserves the history of sector and name changes.
- Daily and quarterly signals are upserted, so the layer always holds the latest view.

**Gold**

- Daily scores rank each stock on relative value (z-scored PE, PB and EV/EBITDA), momentum (RSI and moving average crossovers) and sentiment (analyst target upside).
- Quarterly scores cover quality (margins, ROE and free cash flow), financial health (debt, liquidity and cash burn) and governance (ISS risk scores).
- Index performance aggregates cap-weighted returns with rolling windows.

The pipeline runs in **16 ordered steps**, from fetching raw data to computing gold-layer scores. Airflow triggers the full sequence three times daily (after Asian, European and US market closes), with lighter jobs running hourly (active ticker discovery) and every five minutes (real-time pulse snapshots).

Two guides give the details:

- [Medallion Architecture Guide](docs/guides/medallion.md): schema reference, transform logic and tables
- [Ingestion Guide](docs/guides/ingestion.md): fetchers, loaders and the 16 steps

---

## Dashboard

The web dashboard is a Blazor Server application running on Cloud Run. It reads only from the gold layer and presents three main views.

**Overview**

- Index performance cards
- Sector heatmaps
- Largest gains and losses across the three regions

**Stock explorer**

- Daily and quarterly scores of a stock
- Price charts and fundamental metrics
- Health warnings
- Comparison across sectors with z-score distributions

**Pulse (live)**

- The most active stocks across all indices, updated every five minutes through SignalR
- Volume surges, price ranges and intraday quotes

### The choice of Blazor Server

Blazor Server renders on the backend and sends interface changes over a WebSocket. The dashboard queries SQL directly through Entity Framework repositories, so it needs no separate API layer. For an application that mostly reads data and has few concurrent users, this reduces the amount of code to maintain.

The trade-off is one persistent connection per user, which would not scale to thousands of simultaneous sessions. The .NET ecosystem also provides strong typing from the SQL models to the Razor components, so data contract errors appear at compile time.

---

## Orchestration

![Airflow DAGs](docs/images/airflow_dags.png)

Apache Airflow runs on a dedicated GCE VM (e2-medium, Container-Optimized OS) with LocalExecutor and PostgreSQL for metadata storage. It uses four Docker containers:

- webserver
- scheduler
- triggerer
- postgres

Three DAGs handle the workload, from Monday to Friday:

- `stoxx_daily`: full pipeline, at 09:00, 17:00 and 22:00 UTC
- `stoxx_tickers`: discovery of the active tickers, every hour
- `stoxx_pulse`: pulse snapshots, every 5 minutes

All DAGs use `CloudRunExecuteJobOperator` to trigger the pipeline as a Cloud Run job. Airflow itself does not run any data processing; it only schedules and monitors. This decouples scheduling from execution and keeps the VM lightweight.

### Daily pipeline DAG

![Daily DAG Graph](docs/images/daily_dag.png)

The `stoxx_daily` DAG decomposes the pipeline into 5 task groups, each spawning its own Cloud Run job execution. Independent groups run in parallel while downstream tasks wait for their dependencies. Pulse steps (10-13) are excluded here as they are handled by dedicated DAGs (`stoxx_tickers` and `stoxx_pulse`).

| Task | Steps | Depends on |
|------|-------|------------|
| `ohlcv` | 1, 2, 3 | none |
| `signals_daily` | 4, 5, 8 | none |
| `signals_quarterly` | 6, 7, 9 | none |
| `gold_scores` | 14, 15 | `ohlcv`, `signals_daily`, `signals_quarterly` |
| `gold_performance` | 16 | `gold_scores` |

This granularity provides per-group visibility in the Airflow UI, allows individual task retries on failure, and reduces end-to-end runtime through parallel execution.

Details: [Airflow Guide](docs/guides/airflow.md)

---

## Observability

![Datadog Architecture](docs/diagrams/observability.jpg)

Datadog receives three kinds of data.

**Metrics**

- The Datadog Agent runs as a container on the Airflow VM and collects CPU, memory, disk and container metrics.
- A Google Cloud integration, with its own service account, reads the Cloud Run metrics.

**Logs**

- The agent collects the logs through Docker socket autodiscovery.
- The pipeline writes JSON logs with trace identifiers, so a log line leads to the trace that produced it.

**Traces**

- The pipeline is instrumented with `ddtrace`: each of the 16 steps is a span, and the SQL queries of each step are traced.
- Cloud Run jobs send their traces to the agent on the VM through a VPC firewall rule, on port 8126.

The entire Datadog integration is opt-in. Setting `dd_api_key = ""` in Terraform disables all observability resources in a single apply.

Details: [Datadog Guide](docs/guides/datadog.md)

---

## CI/CD & deployment

![CI/CD Pipeline](docs/diagrams/cicd.jpg)

Every push to `main` triggers a GitHub Actions workflow that:

1. Builds Docker images for the pipeline and dashboard
2. Pushes them to Artifact Registry
3. Updates the Cloud Run service (dashboard) and jobs (pipeline, setup)

Cloud Run performs rolling updates: new instances are spun up before old ones are drained. There is no downtime during deployments.

Infrastructure is managed separately through Terraform. The `infra/` directory contains ~25 resources covering networking, compute, IAM, and secrets. Infrastructure changes are applied manually (`terraform apply`), not through CI, to maintain explicit control over production resources.

Details: [Terraform Guide](docs/guides/terraform.md)

---

## Network, secrets & security

### Network isolation

All data-plane traffic stays inside a VPC. The SQL Server VM has no public IP and is reachable only from within the VPC subnet (`10.0.0.0/24`). Cloud Run services and jobs connect to the database through direct VPC networking with egress restricted to `PRIVATE_RANGES_ONLY`, so no database traffic ever traverses the public internet.

Firewall rules follow a deny-all-except model. Internal rules allow SQL traffic on port 1433 and APM trace traffic on port 8126 from the VPC CIDR to the respective VMs. SSH access is restricted to IAP tunnel traffic (`35.235.240.0/20`). Airflow UI access can be granted to a specific admin IP via a Terraform variable (`admin_ip` in gitignored `terraform.tfvars`).

The dashboard is the only public-facing surface. It runs on Cloud Run behind Google's managed load balancer with TLS termination, and serves read-only data from the gold layer. There is no write path from the dashboard to the database.

### Secrets management

Database credentials are stored in **GCP Secret Manager** (`stoxx-db-password`) with automatic multi-region replication. The Cloud Run pipeline job accesses the password at runtime through secret environment variable injection, and only the `stoxx-pipeline` service account holds the `secretmanager.secretAccessor` role for this secret. The dashboard receives the connection string (including password) as a plain environment variable set via Terraform, scoped to its own service account.

CI/CD authentication uses a dedicated `stoxx-ci` service account whose JSON key is stored as a GitHub Actions secret (`GCP_SA_KEY`). This account has only the minimum roles needed: `artifactregistry.writer` to push images and `run.developer` to update deployments. It cannot access the database, secrets, or networking resources.

The Datadog API key is stored in Secret Manager and injected into the pipeline Cloud Run job as a secret environment variable. The Airflow VM receives it through GCP instance metadata attributes, retrieved at startup via the metadata server. The entire Datadog integration is opt-in: setting `dd_api_key = ""` in Terraform removes all observability resources.

### IAM & least privilege

Each workload runs under its own service account with scoped roles.

**`stoxx-pipeline`**

- Role: `secretmanager.secretAccessor`
- Use: access to the database and Datadog secrets

**`stoxx-dashboard`**

- Role: `secretmanager.secretAccessor`
- Use: access to the database secret

**`stoxx-airflow`**

- Roles: `run.invoker`, `run.developer`, `logging.viewer`
- Use: triggering the Cloud Run jobs

**`stoxx-ci`**

- Roles: `artifactregistry.writer`, `run.developer`, `iam.serviceAccountUser`
- Use: deployments from GitHub Actions

**`stoxx-datadog`**

- Roles: `monitoring.viewer`, `compute.viewer`, `cloudasset.viewer`
- Use: reading the Google Cloud metrics

No service account has `editor` or `owner` roles. The CI account can assume pipeline and dashboard identities only for deployment (via `serviceAccountUser`), not for data access.

---

## Data quality

### Idempotency

Every loader and transform is designed to be safely rerunnable. The pipeline uses three strategies, depending on the data.

**Merge on composite key**

- OHLCV loaders check for existing `(symbol, date)` pairs before inserting, so a repeated run skips the rows already loaded.
- Commits happen in batches of 5,000 to 10,000 rows, which limits memory use.

**Truncate per index and reload**

- For volatile data such as daily signals, the loader deletes all rows of an index and inserts the new snapshot in a single transaction.
- The table therefore always reflects the latest fetch, without a partial state.

**Upsert with change detection**

- Silver transforms load the existing rows into memory, compare the values and decide row by row: insert, update or skip.
- Unchanged rows are not touched, which avoids needless writes.

### Transactions & rollback

All database operations run inside explicit transactions with `autocommit=False`. Every loader and transform follows the same pattern:

```
try:
    execute operations (batched commits every 5k-10k rows)
    conn.commit()
except Exception:
    conn.rollback()
    log error and propagate
```

Long-running transforms use periodic commits to avoid holding locks across millions of rows. If a failure occurs mid-batch, the rollback reverts only the uncommitted portion: previously committed batches are idempotent and will be skipped on re-run.

### Resilience & recovery

The SQL Server VM runs on a GCE persistent SSD with daily snapshots for backup. The pipeline job is configured with `max_retries = 1` at the Cloud Run level, so a transient failure (OOM, network blip) triggers an automatic retry of the entire job. At the application level, per-index errors are caught and logged without stopping the pipeline: a failed index is skipped and the remaining indices continue. Subsequent scheduled runs recover naturally because every step is idempotent.

### Savepoints and two-phase commits

The pipeline uses neither. The data volume is moderate and the pipeline runs three times a day. If a transform fails, running the whole step again from bronze typically takes under a minute. Idempotent steps reach the same result as savepoints, with simpler code.

---

## Cost

Running in GCP europe-west1:

| Resource | Monthly cost |
|----------|-------------|
| Compute Engine VM for SQL Server (e2-medium, 30 GB SSD) | ~$25 |
| Compute Engine VM for Airflow (e2-medium, 20 GB) | ~$25 |
| Cloud Run + Artifact Registry | ~$1-5 |
| Datadog (optional, after trial) | ~$50-80 |
| **Total** | **~$50-130/month** |

---

### Cloud deployment

After infrastructure is up, push to `main` to trigger the CI/CD pipeline. Airflow will begin scheduling pipeline runs automatically.

Adding a new index requires only a JSON definition file in `data/definitions/` and running `setup_index.py`. No code changes needed.

---

## Project structure

```
.github/workflows/     GitHub Actions CI/CD
airflow/dags/          Airflow DAG definitions
dashboard/             Blazor Server application (.NET 9 / C#)
data/definitions/      Index configuration files (JSON)
db/ddl/                Database schema scripts (bronze, silver, gold)
db/migration/          DB migration scripts and guide
docker/                Dockerfiles for pipeline and dashboard
docs/guides/           Detailed technical guides
docs/diagrams/         Architecture diagrams
infra/                 Terraform configuration
ingestion/fetchers/    Data fetchers (yfinance API)
ingestion/transforms/  SQL-based transforms (bronze -> silver -> gold)
utils/                 Pipeline orchestrator, config, logging
```

---

## Guides

**[Medallion Architecture](docs/guides/medallion.md)**

- Database schema
- Table contracts
- Transform logic
- Z-score computation

**[Ingestion Pipeline](docs/guides/ingestion.md)**

- Fetcher mechanics
- Loader patterns
- 16-step pipeline walkthrough

**[Airflow Setup](docs/guides/airflow.md)**

- VM configuration
- DAG schedules
- Container architecture
- Debugging

**[Terraform Infrastructure](docs/guides/terraform.md)**

- GCP resources
- Networking
- IAM
- Secrets
- Cost breakdown

**[Datadog Observability](docs/guides/datadog.md)**

- Agent setup
- APM instrumentation
- Log correlation
- GCP integration

**[DB Migration](db/migration/DB_Migration_Guide.md)**

- Cloud SQL to VM migration: 6-step guide with scripts and troubleshooting
