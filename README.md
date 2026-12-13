# RideStream: Real-Time Ride Analytics Lakehouse Platform

[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![AWS](https://img.shields.io/badge/AWS-Cloud-232F3E?logo=amazonaws&logoColor=white)](https://aws.amazon.com/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)

An end-to-end ride-hailing analytics project that demonstrates local event
streaming, cloud data-lake processing, SQL analytics, and an interactive
Streamlit dashboard. The intended pipeline ingests NYC TLC trip records through
Kafka and Spark, stores Parquet data in Amazon S3, transforms it with AWS Glue,
and serves analysis through Athena.

> **Implementation status:** This repository contains the Streamlit dashboard,
> the Kafka producer (`producer.py`), the Kafka-to-S3 Spark stream
> (`spark_to_s3.py`), a sequential Parquet prototype, and Parquet data files.
> The Glue ETL script (`glue_etl.py`) is not currently present; create it
> before running the cleaning stage.

## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Business Questions](#business-questions)
- [Technology Stack](#technology-stack)
- [Repository Structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Configuration and Credentials](#configuration-and-credentials)
- [Run the Local Dashboard](#run-the-local-dashboard)
- [Pipeline Execution Guide](#pipeline-execution-guide)
  - [Phase 1: Local Ingestion and Streaming](#phase-1-local-ingestion-and-streaming-wsl)
  - [Phase 2: AWS Data Processing](#phase-2-aws-data-processing)
  - [Phase 3: Athena Analytics](#phase-3-athena-analytics)
  - [Phase 4: Streamlit Visualization](#phase-4-streamlit-visualization)
- [Analytical Query Examples: Spark SQL and HiveQL](#analytical-query-examples-spark-sql-and-hiveql)
- [Data Quality and Metric Notes](#data-quality-and-metric-notes)
- [Troubleshooting](#troubleshooting)
- [Security](#security)
- [Author and Acknowledgments](#author-and-acknowledgments)

## Project Overview

| | |
|---|---|
| **Domain** | Ride-hailing analytics using NYC TLC / Uber-Lyft-style trip data |
| **Objective** | Demonstrate a scalable lakehouse flow from stream ingestion to interactive analytics |
| **Storage format** | Parquet |
| **Raw S3 prefix** | `s3://ridestream-bda-233/raw/` |
| **Processed S3 prefix** | `s3://ridestream-bda-233/processed/` |
| **Athena table** | `processed` |
| **Dashboard entry point** | `Dashboard/dashboard.py` |

The dashboard uses PyAthena to aggregate trip, fare, and timestamp metrics in
Athena, then refreshes the UI every 30 seconds. It presents demand trends,
pickup-zone demand, fare components, request-to-pickup wait times, and
long-duration trip indicators. Refreshing the dashboard does not itself ingest
new trips or run the Glue ETL job; upstream streaming and processing must be
active for newly arriving data to appear.

## Architecture

### Pipeline flow

```text
NYC TLC Parquet dataset
        |
        v
Python producer ------------> Kafka topic: ride-stream
                                      |
                                      v
                           Spark Structured Streaming
                                      |
                                      v
                           Amazon S3 raw/ (Parquet)
                                      |
                            AWS Glue crawler
                                      |
                                      v
                         AWS Glue ETL job (PySpark)
                                      |
                                      v
                       Amazon S3 processed/ (Parquet)
                                      |
                    Glue crawler / Data Catalog table
                                      |
                         Amazon Athena / SQL
                                      |
                                      v
                 Streamlit + PyAthena + Plotly dashboard
```

### Architecture diagram

> **Insert your architecture diagram here.** Suggested file:
> `docs/architecture.png`. Include the WSL/Kafka/Spark boundary, AWS services,
> S3 raw and processed prefixes, Glue Data Catalog, Athena, and the dashboard.

## Business Questions

| Business question | Dashboard view | Important limitation |
|---|---|---|
| When does ride demand peak? | Demand trend by pickup hour and top pickup locations | Counts reflect trips in the queried data and selected filters |
| Where is demand concentrated? | Top 10 pickup location IDs | `PULocationID` is an ID, not a human-readable zone name |
| Where might fares be higher? | Average base fare by hour/location and fare-component chart | No surge multiplier is present, so surge cannot be confirmed |
| Are pickup waits elevated? | Request-to-on-scene and request-to-pickup intervals | Historical completed-trip intervals are not live ETAs |
| Are there unusually long trips? | P95 trip-time indicators by pickup zone | An outlier is a review candidate, not proof a trip is stuck |
| Where are drivers available? | Not currently measurable | Driver supply/status data is not in the listed trip columns |

## Technology Stack

- **Local environment:** WSL Ubuntu, VS Code, Python
- **Streaming:** Apache Kafka in KRaft mode, `kafka-python`
- **Processing:** Apache Spark / PySpark Structured Streaming
- **Cloud storage:** Amazon S3
- **Catalog and ETL:** AWS Glue Crawler, Data Catalog, and PySpark job
- **Querying:** Amazon Athena
- **Visualization:** Streamlit, PyAthena, Pandas, Plotly, `streamlit-autorefresh`
- **Source format:** NYC TLC Parquet

## Repository Structure

### Files currently in this repository

```text
RideStream_Project/
├── .env.example
├── .gitignore
├── producer.py
├── spark_to_s3.py
├── Dashboard/
│   ├── dashboard.py
│   └── requirements.txt
├── README.md
├── nyc_2024-01.parquet
├── ride_sequential_pipeline.py
└── sequential_output.parquet
```

### Intended end-to-end pipeline layout

```text
RideStream_Project/
├── producer.py                 # Parquet-to-Kafka producer
├── spark_to_s3.py              # Kafka-to-S3 Spark streaming job
├── glue_etl.py                 # Not yet present: AWS Glue transformation script
├── Dashboard/
│   ├── dashboard.py
│   └── requirements.txt
├── data/
│   └── nyc_2024-01.parquet     # Optional: keep large data outside Git
└── README.md
```

The present `ride_sequential_pipeline.py` is a local sequential-processing
prototype; it is not the Kafka/Spark streaming job. It accepts a Parquet file
path and writes `sequential_output.parquet` to the current working directory.

## Prerequisites

### WSL / local machine

- WSL 2 with Ubuntu
- Java JDK compatible with the selected Spark release
- Apache Kafka distribution with KRaft configuration
- Apache Spark with PySpark
- Python 3 and `venv`
- AWS CLI v2
- Access to the NYC TLC Parquet dataset

Install common Ubuntu utilities and Java:

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk python3 python3-venv python3-pip curl
java -version
python3 --version
```

Install Kafka and Spark separately using versions compatible with your Java,
Spark, Scala, and Hadoop distributions. Keep those versions consistent when
passing Kafka/S3 connector packages to `spark-submit`.

### AWS

- An AWS account with permissions for the required S3 bucket, Glue, and Athena
- An Athena query-results S3 location in the same AWS Region
- An IAM role for Glue with access to the raw/processed prefixes and Glue Catalog
- AWS credentials configured locally for the identity used by the dashboard and
  Spark (`aws configure` or an AWS CLI profile)

## Configuration and Credentials

From the project root in WSL:

```bash
cp .env.example .env
```

Edit `.env` and set values for the Athena connection:

```dotenv
AWS_REGION=ap-southeast-2
ATHENA_S3_STAGING_DIR=s3://YOUR_BUCKET/athena-results/
ATHENA_SCHEMA_NAME=YOUR_GLUE_DATABASE

# Optional. Leave both blank to use AWS CLI/profile or role credentials.
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
```

Use the real Athena query-results S3 path and Glue database name from your AWS
account. The `.env` file is git-ignored; never commit it. Prefer short-lived
credentials, an AWS profile, or an IAM role over long-lived access keys.

Configure a local AWS profile if using profile-based credentials:

```bash
aws configure --profile ridestream
aws sts get-caller-identity --profile ridestream
export AWS_PROFILE=ridestream
```

The dashboard's `load_dotenv()` reads `.env`; AWS SDK credentials can also be
resolved from the environment, profile, or an attached IAM role.

## Run the Local Dashboard

From WSL, with the project available under `/mnt/c`:

```bash
cd "/mnt/c/Users/23354/Desktop/PDC Project/RideStream_Project"
python3 -m venv ~/myenv
source ~/myenv/bin/activate
python -m pip install -r Dashboard/requirements.txt
streamlit run Dashboard/dashboard.py
```

Open the local address printed by Streamlit, usually
[`http://localhost:8501`](http://localhost:8501). Stop the app with **Ctrl+C**.

The dashboard needs the Athena Data Catalog database/table and query-results
location to exist before it can load data. Its automatic refresh re-queries
Athena at most once per 30-second cache window; the sidebar's **Refresh now**
button clears Streamlit's cache and reruns the query.

## Pipeline Execution Guide

> Kafka producer and Spark streaming scripts are included. AWS Glue setup still
> requires creating the Glue job and its `glue_etl.py` script. Configure AWS
> services and permissions before running the cloud stages.

### Phase 1: Local Ingestion and Streaming (WSL)

#### 1. Start Kafka in KRaft mode

Download and extract an Apache Kafka binary distribution, then set its path.
Replace the version placeholder with the Kafka release you installed:

```bash
export KAFKA_HOME="$HOME/kafka"
cd "$KAFKA_HOME"
```

For a fresh local KRaft broker, format the storage once and start Kafka:

```bash
KAFKA_CLUSTER_ID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
"$KAFKA_HOME/bin/kafka-storage.sh" format \
  -t "$KAFKA_CLUSTER_ID" \
  -c "$KAFKA_HOME/config/kraft/server.properties"
"$KAFKA_HOME/bin/kafka-server-start.sh" \
  "$KAFKA_HOME/config/kraft/server.properties"
```

Keep the broker terminal open. In a second WSL terminal, create and verify the
topic:

```bash
export KAFKA_HOME="$HOME/kafka"
"$KAFKA_HOME/bin/kafka-topics.sh" \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic ride-stream \
  --partitions 3 \
  --replication-factor 1

"$KAFKA_HOME/bin/kafka-topics.sh" \
  --bootstrap-server localhost:9092 \
  --describe --topic ride-stream
```

The advertised listener in Kafka's KRaft `server.properties` must be reachable
from the WSL producer and Spark process (commonly `localhost:9092` for a
single-machine setup).

#### 2. Run the Python producer

`producer.py` reads the NYC TLC Parquet data in batches, serializes complete
records as JSON, and publishes up to 500,000 records to the `ride-stream` topic
at a target of 1,000 records per second. Run it from the project root:

```bash
cd "/mnt/c/Users/23354/Desktop/PDC Project/RideStream_Project"
source ~/myenv/bin/activate
python -m pip install kafka-python pandas pyarrow
python producer.py
```

Override its defaults with `--file`, `--records`, `--rate`, `--topic`, or
`--bootstrap-servers` when needed. The input file in the current repository is
`nyc_2024-01.parquet`.

#### 3. Start Spark Structured Streaming to S3

`spark_to_s3.py` reads JSON messages from Kafka, parses all 24 NYC TLC columns
with an explicit schema, and writes raw Parquet to
`s3a://ridestream-bda-233/raw/` every 20 seconds. It uses
`/tmp/spark-checkpoint-ride` to resume Kafka offsets and file-sink progress.

The script pins the Spark Kafka connector to Spark 3.5.0 / Scala 2.12 and
Hadoop S3A connector to Hadoop 3.3.4. Use a matching Spark 3.5.x installation;
if your Spark/Hadoop versions differ, update the connector coordinates in
`spark_to_s3.py` to match.

```bash
python -m pip install "pyspark==3.5.0"
spark-submit spark_to_s3.py
```

The Spark runtime must have AWS credentials and the S3A filesystem connector
available. Use an AWS profile/role or another secure credential-provider
mechanism; do not put credentials in the script. The script downloads the
connector packages declared in its Spark configuration.

##### Trigger Glue ETL after Spark writes raw Parquet

The Spark script writes to S3; it does not start Glue directly. Avoid calling
`StartJobRun` in every Spark micro-batch: S3 can emit several object-created
events per batch, and repeated Glue runs may overlap or process incomplete
output. Configure an event-based Glue workflow instead:

1. Enable Amazon EventBridge notifications for the `ridestream-bda-233` S3
   bucket.
2. Create a Glue Workflow containing the ETL job.
3. Add an event-based trigger to the workflow, using an EventBridge rule for
   `Object Created` events from that bucket with object key prefix `raw/` and
   suffix `.parquet`.
4. Configure the trigger's event batching/window if available, so multiple
   Parquet files from a Spark micro-batch are grouped before the workflow
   starts.
5. Ensure the Glue role can read `raw/` and write `processed/`. Keep the event
   filter restricted to `raw/` so output files do not retrigger the same ETL
   workflow.
6. Test with one Spark batch and confirm one workflow run processes all files
   in the event batch. Make the ETL job idempotent because S3 events can be
   delivered more than once.

### Phase 2: AWS Data Processing

#### 4. Catalog the raw prefix with AWS Glue

1. In AWS Glue, create a database (for example, `ridestream_db`).
2. Create an IAM role that allows Glue to read
   `s3://ridestream-bda-233/raw/`, write to `s3://ridestream-bda-233/processed/`,
   and update the Glue Data Catalog.
3. Create and run a Glue Crawler with the raw S3 prefix as its data source and
   the database as its target.
4. Confirm the discovered table and columns in the Glue Data Catalog.

Keep any S3 data locations and catalog names consistent with the values in the
dashboard `.env`.

#### 5. Run the AWS Glue ETL job

The `glue_etl.py` job should read the raw Catalog table, remove nulls,
duplicates, and invalid/negative values, then write cleaned Parquet to
`s3://ridestream-bda-233/processed/`.

Upload the script to an S3 location accessible to Glue:

```bash
aws s3 cp glue_etl.py s3://YOUR_BUCKET/glue-scripts/glue_etl.py \
  --region ap-southeast-2
```

In the AWS Glue console, create a **Spark / PySpark ETL job**, choose the
appropriate Glue version and IAM role, and set the script path to the uploaded
object. Configure the raw database/table and processed S3 destination using
job parameters or the script's documented settings. Run the job and check the
Glue job logs for errors.

Optionally start an already-created job from the CLI:

```bash
aws glue start-job-run \
  --job-name YOUR_GLUE_JOB_NAME \
  --region ap-southeast-2
```

#### 6. Catalog the processed prefix

Create a second Glue Crawler for `s3://ridestream-bda-233/processed/`, targeting
the same or a dedicated Glue database. Run it after the ETL job succeeds.
Confirm the resulting table name (the dashboard currently queries `processed`)
and verify its columns and types.

### Phase 3: Athena Analytics

#### 7. Configure Athena and run SQL

In Athena:

1. Select the Glue Data Catalog database containing the processed table.
2. Set the Athena query result location to an S3 prefix, for example
   `s3://YOUR_BUCKET/athena-results/`.
3. Confirm the `processed` table is visible and inspect a few records.
4. Run the example analysis queries in
   [Analytical Query Examples: Spark SQL and HiveQL](#analytical-query-examples-spark-sql-and-hiveql).

Athena uses the Trino/Presto SQL engine; it does not provide separate Spark SQL
and HiveQL engine modes. The six query examples below are grouped as three
Spark SQL and three HiveQL analyses. Run them in the matching engine against
the processed data. To execute them in Athena, use Athena-compatible syntax:
replace Spark/Hive timestamp parsing with
`hour(from_iso8601_timestamp(pickup_datetime))` and use Athena's
`approx_percentile(value, percentile)` where a percentile aggregate is needed.
Verify timestamp parsing against the actual column type.

### Phase 4: Streamlit Visualization

#### 8. Launch the dashboard

Ensure `.env` is configured and the processed Athena table is available, then:

```bash
cd "/mnt/c/Users/23354/Desktop/PDC Project/RideStream_Project"
source ~/myenv/bin/activate
python -m pip install -r Dashboard/requirements.txt
streamlit run Dashboard/dashboard.py
```

The dashboard's Athena aggregation uses:
`request_datetime`, `on_scene_datetime`, `pickup_datetime`,
`dropoff_datetime`, `PULocationID`, `hvfhs_license_num`,
`base_passenger_fare`, `tips`, `tolls`, `sales_tax`,
`congestion_surcharge`, `airport_fee`, and `trip_time`. It uses
The dashboard uses the datetime columns in `processed` as Athena timestamps.
Do not pass timestamp-typed columns to `from_iso8601_timestamp()`, which accepts
strings. Verify the Catalog with `DESCRIBE processed;` if the table schema
changes. Aggregating in Athena reduces data transferred to Streamlit compared
with downloading every trip row, although each cache refresh still scans data
unless the table is partitioned and the query filters on those partitions.

## Analytical Query Examples: Spark SQL and HiveQL

These six examples cover demand, fare patterns, and unusually long trips. The
first three are Spark SQL; the last three are HiveQL. Athena uses a different
SQL engine, so use the Athena-compatible equivalents described above when
running them in Athena.

### Spark SQL

#### Query 1 — Trips by hour

```sql
SELECT
    hour(to_timestamp(pickup_datetime)) AS hour_of_day,
    COUNT(*) AS total_trips
FROM processed
GROUP BY 1
ORDER BY 1;
```

#### Query 2 — Top pickup locations

```sql
SELECT
    PULocationID,
    COUNT(*) AS total_trips
FROM processed
GROUP BY PULocationID
ORDER BY total_trips DESC
LIMIT 10;
```

#### Query 3 — Average base fare by hour

```sql
SELECT
    hour(to_timestamp(pickup_datetime)) AS hour_of_day,
    AVG(base_passenger_fare) AS average_base_fare
FROM processed
GROUP BY 1
ORDER BY 1;
```

### HiveQL

#### Query 4 — Average base fare by pickup location

```sql
SELECT
    PULocationID,
    COUNT(*) AS total_trips,
    AVG(base_passenger_fare) AS average_base_fare
FROM processed
GROUP BY PULocationID
HAVING COUNT(*) >= 10
ORDER BY average_base_fare DESC
LIMIT 20;
```

#### Query 5 — Trip-time distribution by pickup location

```sql
SELECT
    PULocationID,
    COUNT(*) AS total_trips,
    AVG(trip_time) AS average_trip_time,
    percentile_approx(trip_time, 0.50) AS median_trip_time,
    percentile_approx(trip_time, 0.95) AS p95_trip_time
FROM processed
WHERE trip_time > 0
GROUP BY PULocationID
ORDER BY p95_trip_time DESC
LIMIT 20;
```

#### Query 6 — Long-trip outlier candidates

This example finds records above an approximate global 95th-percentile
duration. It is a screening query, not a definitive stuck-trip detector.

```sql
WITH duration_threshold AS (
    SELECT percentile_approx(trip_time, 0.95) AS p95_trip_time
    FROM processed
    WHERE trip_time > 0
)
SELECT
    p.PULocationID,
    p.trip_time,
    p.trip_miles,
    p.base_passenger_fare
FROM processed AS p
CROSS JOIN duration_threshold AS t
WHERE p.trip_time > t.p95_trip_time
ORDER BY p.trip_time DESC
LIMIT 100;
```

## Data Quality and Metric Notes

- The dashboard's demand counts are computed from the Athena result set after
  the active company and pickup-hour filters are applied.
- Total fare revenue is the sum of `base_passenger_fare`; it may not equal
  company gross bookings or driver earnings.
- Average base fare does not identify surge pricing without a surge multiplier,
  timestamped price quote, or comparable base-vs-final fare fields.
- A long `trip_time` or statistical outlier is not enough to conclude that a
  trip is stuck. Operational confirmation needs trip status, event timestamps,
  route progression, or GPS data.
- Driver availability needs supply-side data such as driver location, online
  status, and timestamp. Completed trip data alone cannot show available
  drivers.
- The dashboard uses pickup location IDs. Join a licensed TLC zone lookup table
  to display readable borough/zone names.
- Validate the unit and type of `trip_time` in the source and Glue Catalog
  before interpreting it or setting delay thresholds.
- The 30-second UI refresh is not proof that the upstream producer, Spark query,
  and Glue pipeline are all updating at that cadence.

## Troubleshooting

| Symptom | Likely cause | What to check |
|---|---|---|
| `streamlit: command not found` | The virtual environment is inactive or Streamlit is not installed there | Run `source ~/myenv/bin/activate`, then `python -m pip install -r Dashboard/requirements.txt` |
| `File does not exist: dashboard.py` | Command was run from a directory that does not contain the target | From the project root run `streamlit run Dashboard/dashboard.py` |
| Kafka connection refused | Broker is not running or listener is not reachable | Check the Kafka terminal and `--bootstrap-server localhost:9092`; verify the KRaft advertised listener |
| Topic does not exist | Topic creation failed or producer uses a different topic name | Run `kafka-topics.sh --list --bootstrap-server localhost:9092`; use `ride-stream` consistently |
| Spark cannot find Kafka source | Spark Kafka connector package is missing or version-incompatible | Match Spark/Scala connector coordinates to your installed Spark version |
| Spark cannot write to S3 | AWS identity or S3A dependencies/configuration are missing | Check `aws sts get-caller-identity`, IAM permissions, Hadoop AWS connector, and credential provider |
| Glue crawler finds no data | Raw/processed prefix is empty, wrong, or not Parquet | Check S3 object keys, crawler target, file format, and Glue role permissions |
| Glue job fails | Script path, role, job parameters, or schema do not match | Inspect the Glue job run logs and confirm S3/Data Catalog access |
| Athena says schema/database does not exist | Wrong Glue database selected or `.env` schema name is wrong | Compare `ATHENA_SCHEMA_NAME` with the Glue Data Catalog database |
| Athena says table not found | Processed crawler has not run or table has a different name | Inspect Athena tables and crawler output; update the query/table configuration |
| Athena result-location error | Query result S3 path is missing or inaccessible | Configure Athena's result location and ensure the identity can write there |
| Dashboard shows no rows | Query returns no data, filters exclude rows, or source has not been processed | Run `SELECT COUNT(*) FROM processed;`, inspect sample rows, and reset filters |
| Hourly demand appears only at `00:00` | Input timestamps may all be midnight or parsed unexpectedly | Inspect raw `pickup_datetime` values and compare them with the hour aggregation |
| AWS access denied | Active profile/role lacks required permissions | Check `aws sts get-caller-identity` and grant least-privilege S3, Glue, and Athena access |

## Security

- Do not commit `.env`, access keys, secret keys, AWS session tokens, or private
  datasets.
- Use IAM roles or short-lived profile credentials where possible.
- Grant only the S3, Glue, and Athena permissions needed for the pipeline.
- If an AWS key was exposed in source, a screenshot, or chat, deactivate and
  rotate it immediately; deleting it from the current file does not invalidate
  it.
- Consider adding `data/` and large Parquet files to `.gitignore` if they are
  not intended to be distributed.

## Author and Acknowledgments

**Author:** `[Your Name]`  
**University:** `[Your University / Department]`

Update the author and university placeholders before publishing the repository.

Acknowledgments:

- NYC Taxi & Limousine Commission (TLC) for public trip data.
- The Apache Kafka and Apache Spark communities.
- Amazon Web Services documentation for S3, Glue, and Athena.
