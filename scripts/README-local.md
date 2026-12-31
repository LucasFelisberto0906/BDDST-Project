# Local execution (Linux / WSL)

Run these commands from the repository root. The scripts use the existing
`bddst-local` Minikube context and namespace and the existing Docker container
`bddst-kafka`. They do not target the university cluster.

## Daily workflow

```bash
bash scripts/setup_local.sh
bash scripts/start_local.sh
bash scripts/status_local.sh
bash scripts/check_local.sh
```

Open http://127.0.0.1:8050 (dashboard) and http://127.0.0.1:8000/docs (API).
The normal start mode runs Phoenix port-forward, REST API, dashboard,
weather processor, DMI producer, ML consumer and continuous live forecast
producer. It reuses existing historical tables and models.

For continuous Energinet producers, plus periodic sequential processing of
prices/realtime and archiving of all three processed streams:

```bash
bash scripts/start_local.sh --full
```

This mode runs a continuous weather Spark session and at most one additional
streaming job at a time; the other two streams are processed in available-now
jobs, so they have extra scheduling latency. Set STREAM_EXTRA_INTERVAL
(default 300 seconds) to adjust the wait between cycles. Each cycle includes
the job runtimes. Extra mode may require more host memory.

`status_local.sh` reports process state, Kubernetes pods, Kafka end offsets
(not consumer lag), HTTP health and current weather/predictions.
`check_local.sh` checks both areas, compares recent historical counts between
Phoenix and REST, validates live fields and receives a WebSocket message.
It warns about stale weather/forecasts. Passing it does not prove throughput,
fault tolerance, or that new observations arrived after startup.

## Batch and offline jobs

Refresh historical data only when needed:

```bash
kubectl config use-context bddst-local
bash scripts/run_batch_local.sh
```

That calls the existing five-stage historical pipeline. It contacts the APIs
and overwrites processed HDFS snapshots; Phoenix UPSERT preserves existing
keys outside the new snapshot. It needs already-provisioned tables.

For a separate finite streaming test, first stop continuous streaming:

```bash
bash scripts/stop_local.sh
bash scripts/run_streaming_once.sh
```

This reuses the repository's existing sequential one-shot pipeline. To run
prediction history archiving, use the separate foreground command:

```bash
bash scripts/run_prediction_archive.sh
```

Stop the archive with Ctrl+C. It uses its own checkpoint and needs another
Spark JVM, so run it separately on memory-limited hosts.

## Stopping

```bash
bash scripts/stop_local.sh
# Optionally also stop, but do not delete, local Minikube and Kafka:
bash scripts/stop_local.sh --infrastructure
```

The scripts intentionally stop only process groups they started. Stop old
manually launched processes once before switching to these scripts. Nothing
deletes HDFS data, Kafka topics, models, tables, or checkpoints. Logs and PID
records live outside the repo under ~/.local/state/bddst/<checkout-hash>/ (or
XDG_STATE_HOME). Start refuses unmanaged listeners and checks known module
processes to avoid duplicate dashboard/streaming services.

## Prerequisites and limits

Setup resumes an already-provisioned Minikube profile and Kafka container,
syncs uv, waits for existing local Kubernetes resources, and creates missing
Kafka topics using the existing script. It deliberately does not install a
brand-new cluster, Helm releases, Phoenix schemas, or Kafka container from
scratch, and does not reload historical data. These are one-time provisioning
tasks for a fresh machine. Existing local cluster data and checkpoint paths
are preserved.

The forecast producer is run without --once to use its continuous mode;
external DMI/Energinet outages and publication schedules still limit freshness.
The default dashboard profile avoids concurrent Spark batch/archive jobs on
memory-constrained laptops. For full mode, monitor memory and logs.
