import argparse
import csv
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import shutil
import statistics
import subprocess
import tempfile
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
os.chdir(ROOT)
CONTEXT = "bddst-local"
RUN = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
OUT = ROOT / "experiments" / "scalability" / f"batch_{RUN}"
HDFS_ROOT = f"/data/danish-electricity-intelligence/processed/_benchmarks/{RUN}"


def save_rows(rows):
    with (OUT / "batch_results.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--repeats", type=int, default=2)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be at least one")
    current = subprocess.check_output(["kubectl", "config", "current-context"], text=True).strip()
    if current != CONTEXT:
        raise SystemExit(f"Select the local context first: kubectl config use-context {CONTEXT}")

    source = (ROOT / "src/batch_layer/historical_processing.py").read_text()
    submit = (ROOT / "infrastructure/kubernetes/submit_spark.sh").read_text()
    original_destination = '"/data/danish-electricity-intelligence/processed"'
    if source.count(original_destination) != 1:
        raise SystemExit("Cannot safely locate the processed HDFS destination. No jobs submitted.")
    if source.count("spark = (") != 1 or source.count("spark.stop()") != 1:
        raise SystemExit("Cannot safely instrument the Spark job. No jobs submitted.")
    if len(re.findall(r"(?<=spark\.cores\.max=)\d+", submit)) != 1:
        raise SystemExit("Cannot safely locate spark.cores.max. No jobs submitted.")
    if not re.search(r"spark\.executor\.cores=1\b", submit):
        raise SystemExit("Expected one core per executor for this experiment.")

    OUT.mkdir(parents=True)
    rows = []
    with tempfile.TemporaryDirectory(prefix="bddst-batch-eval-") as workdir:
        work = Path(workdir)
        shutil.copy(ROOT / "infrastructure/kubernetes/configure_spark.sh", work)
        for rep in range(1, args.repeats + 1):
            # Alternate execution order to reduce systematic warm-up bias.
            order = (1, 2) if rep % 2 else (2, 1)
            for cores in order:
                label = f"cores{cores}_trial{rep}"
                destination = HDFS_ROOT + "/" + label
                benchmark = source.replace(original_destination, f'"{destination}"')
                benchmark = benchmark.replace("spark = (",
                    "import time as benchmark_time\nBENCHMARK_START = benchmark_time.perf_counter()\nspark = (", 1)
                benchmark = benchmark.rstrip() + '\nprint(f"BENCHMARK_RUNTIME_SECONDS={benchmark_time.perf_counter() - BENCHMARK_START:.6f}")\n'
                assert original_destination not in benchmark
                job = work / f"benchmark_{RUN}_{label}.py"
                job.write_text(benchmark)

                submit_script = work / "submit_benchmark.sh"
                submit_script.write_text(re.sub(r"(?<=spark\.cores\.max=)\d+", str(cores), submit))
                log = OUT / f"{label}.log"
                print(f"Running {label}, writing isolated HDFS output {destination}", flush=True)
                started = time.perf_counter()
                with log.open("w") as file:
                    completed = subprocess.run(
                        ["bash", str(submit_script), str(job), CONTEXT],
                        stdout=file, stderr=subprocess.STDOUT, cwd=ROOT,
                    )
                elapsed = time.perf_counter() - started

                output = log.read_text(errors="replace")
                runtime = re.search(r"BENCHMARK_RUNTIME_SECONDS=([0-9.]+)", output)
                count = re.search(r"Final record count:\s*(\d+)", output)
                executors = set(re.findall(r"Granted executor ID (\S+)", output))
                if completed.returncode or not runtime or not count or "All Historical Datasets Successfully Stored" not in output:
                    print(output[-5000:])
                    raise RuntimeError(f"Benchmark run failed; see {log}")
                row = {
                    "requested_cores": cores,
                    "trial": rep,
                    "observed_executor_ids": len(executors),
                    "spark_runtime_seconds": round(float(runtime.group(1)), 3),
                    "submission_wall_seconds": round(elapsed, 3),
                    "integrated_output_rows": int(count.group(1)),
                    "hdfs_output": destination,
                }
                rows.append(row)
                save_rows(rows)
                print(row, flush=True)

    counts = {r["integrated_output_rows"] for r in rows}
    if len(counts) != 1 or 0 in counts:
        raise SystemExit(f"Output count changed across trials: {counts}")
    medians = {
        n: statistics.median(r["spark_runtime_seconds"] for r in rows if r["requested_cores"] == n)
        for n in (1, 2)
    }
    print(f"Median Spark runtime (s): {medians}")
    print(f"Observed speedup 1->2 cores: {medians[1]/medians[2]:.3f}x")
    if any(r["observed_executor_ids"] != r["requested_cores"] for r in rows):
        print("WARNING: observed executor registrations differ from requested cores; inspect Spark logs.")
    print(f"Results: {OUT / 'batch_results.csv'}")
    print(f"Isolated HDFS outputs retained in {HDFS_ROOT}; production output untouched.")


if __name__ == "__main__":
    main()
