# Historical Batch Pipeline

## 1. Architecture Overview

The historical batch layer integrates electricity and weather data through a distributed storage and processing architecture.

```text
Energinet API       DMI API
      |                |
      +-------+--------+
              |
       Python Ingestion
              |
          Raw JSON
              |
             HDFS
              |
          Spark SQL
              |
     Processed Parquet
              |
     Data Quality Validation
              |
   ML and Serving Integration
```

## 2. Infrastructure Requirements

- Kubernetes cluster and accessible namespace.
- HDFS with three DataNodes.
- Apache Spark 3.5.6 with two workers.
- Bitnami Spark Helm chart version 9.4.1.
- Python environment managed through uv.
- kubectl and Helm command-line tools.

## 3. Spark Deployment

For a new environment where Spark is not already deployed:

```bash
helm repo add bitnami https://charts.bitnami.com/bitnami

helm install spark bitnami/spark \
  --version 9.4.1 \
  --namespace nuram26-personal \
  -f infrastructure/helm/spark-values.yaml
```

Apply the additional driver network policy:

```bash
kubectl apply \
  -n nuram26-personal \
  -f infrastructure/kubernetes/spark-driver-networkpolicy.yaml
```

Replace the namespace with the target environment's namespace when necessary.

The deployment assumes an existing compatible HDFS installation accessible through `namenode:9000`.

## 4. Pipeline Components

| Component | Responsibility |
|---|---|
| historical_ingestion.py | API retrieval, pagination, retries and raw JSON persistence |
| historical_processing.py | Cleaning, aggregation, temporal alignment and joins using Spark SQL |
| validate_historical.py | Independent validation of the processed dataset |
| configure_spark.sh | Spark runtime user configuration |
| upload_historical.sh | Transfer of local raw JSON files to HDFS |
| submit_spark.sh | Distributed Spark application submission |
| run_historical_pipeline.sh | End-to-end pipeline orchestration |

## 5. Execution Instructions

All commands should be executed from the repository root.

### Install Python dependencies

```bash
uv sync --locked
```

### Execute the complete pipeline

```bash
START_DATE=2026-06-01 END_DATE=2026-12-01 \
bash infrastructure/kubernetes/run_historical_pipeline.sh
```

The start date is inclusive and the end date is exclusive, expressed as Danish local dates.

**Warning:** Running the complete pipeline retrieves data again and overwrites the existing historical raw and processed datasets.

### Process existing HDFS data without downloading again

```bash
bash infrastructure/kubernetes/submit_spark.sh \
  src/batch_layer/historical_processing.py
```

This operation overwrites the processed dataset but preserves the raw data.

### Validate the existing processed dataset

```bash
bash infrastructure/kubernetes/submit_spark.sh \
  src/batch_layer/validate_historical.py
```

This operation reads the existing processed dataset without overwriting it.

### Perform an isolated ingestion test

```bash
START_DATE=2026-08-01 END_DATE=2026-08-02 \
RAW_DIR=data/raw/test \
uv run --locked python src/batch_layer/historical_ingestion.py
```

This retrieves a small dataset without overwriting the main historical dataset. Do not execute the HDFS upload script for this isolated test.

## 6. Verified Implementation Results

| Metric | Observed result |
|---|---:|
| Historical period | Six months |
| Raw records | 61,298 |
| Raw historical storage | 24,591,083 bytes |
| Processed records | 8,589 |
| Processed storage | 417,818 bytes |
| Storage reduction | 98.30% |
| Historical data coverage | 97.76% |
| HDFS DataNodes | 3 |
| HDFS replication factor | 3 |
| Active Spark executors | 2 |
| Duplicate processed keys | 0 |
| Processed records containing nulls | 0 |

The storage reduction results from hourly aggregation, attribute selection, joins and Parquet encoding with Snappy compression. It should not be interpreted as a compression-only measurement.

## 7. Architectural Limitations

- API ingestion is sequential and accumulates paginated responses in memory.
- External API response times and rate limits constrain ingestion performance.
- Missing weather observations reduce temporal coverage.
- The Spark runtime configuration depends on the selected container image.
- The legacy Spark image introduces maintenance and security concerns.
- HDFS replication provides storage redundancy, but the single NameNode remains a potential single point of failure.
- The single Spark master also represents a potential availability limitation.
- Formal scalability benchmarks and controlled failure-recovery experiments have not been conducted.
- Integration with the machine-learning and serving layers remains to be verified.

The implementation demonstrates distributed storage, distributed processing, automated execution and data-quality validation within the educational Kubernetes environment.