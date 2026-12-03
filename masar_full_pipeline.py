#!/usr/bin/env python3
"""
Masar Mini-Lakehouse: the whole five-day project (Labs 01-08) in one Python file
================================================================================

Course : Modern Data Engineering for AI Systems (SDA-DSC-214), SDAIA Academy
Student: Fahad Alanazi (GitHub: alhmsiSWE)

What this file is
-----------------
During the course, every lab ran in its own daily notebook (day01 ... day05),
and each day continued from the previous day's saved state (the "handoff" zip).
That is how the course is graded, and those five executed notebooks stay in
this repository as the official evidence.

This file chains the same eight labs (plus the Day 2 dbt run) in ONE process,
in dependency order, from the fixed raw sources to the final AI/BI products:

    raw CSV/JSON -> Lab 01 Bronze -> Lab 02 scan/cost
                 -> Lab 03a staging -> Lab 03b Silver MERGE -> dbt (Day 2)
                 -> Lab 04a Delta correction -> Lab 04b maintenance/recovery
                 -> Lab 05 Kafka streaming -> Lab 06 Great Expectations gate
                 -> Lab 07 Gold release + controlled failure
                 -> Lab 08 BI/AI consumers + CSV exports

It calls the course's own lab functions (package `masar`), exactly as the daily
notebooks call them, so the numbers are produced by the real engines (Spark,
Delta Lake, dbt, Kafka, Great Expectations), not by hard-coded values. At the
end it compares every day's metrics with the course reference values in
`expected/day0N.json` and exits with code 1 if anything differs.

How to run it (Google Colab)
----------------------------
1. Open a NEW Colab notebook. Runtime > Change runtime type:
   CPU, Runtime version 2026.07 (Python 3.12). Do not use Python 3.13.
2. Run these two lines in one cell (about 15-25 minutes in total):

       !git clone -q https://github.com/alhmsiSWE/modernDataEngineering.git
       !python modernDataEngineering/masar_full_pipeline.py 2>&1 | tee full_run.log

The script works in its own folder (/content/masar-fullrun by default). It never
touches the daily project folder or the handoff archives.

Options
-------
    --workdir PATH   where to clone the course code (default /content/masar-fullrun)
    --no-install     do not install packages/Java (for an already prepared machine)
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

# The course code version this project was built and tested with.
# Pinning the commit keeps the run reproducible even if the course repo changes.
COURSE_REPOSITORY = "https://github.com/almiyead-rgb/masar-ai-data-engineering-ksu.git"
COURSE_COMMIT = "e5d3d6977e9ae159b2df23e6d41625fd1029131f"
DEFAULT_WORKDIR = Path("/content/masar-fullrun")


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
STARTED = time.monotonic()


def banner(title: str) -> None:
    """Print a clear section header with the elapsed time."""
    minutes = (time.monotonic() - STARTED) / 60
    print(f"\n{'=' * 72}\n[{minutes:5.1f} min] {title}\n{'=' * 72}", flush=True)


def show(label: str, value) -> None:
    print(f"  {label}: {json.dumps(value, ensure_ascii=False, default=str)}", flush=True)


def money(value) -> str:
    """Format a fare total the same way the course does (two decimals, SAR)."""
    return format(Decimal(str(value)), ".2f")


def prepare_course_code(workdir: Path, install: bool) -> Path:
    """Clone the pinned course code into a fresh folder and prepare the runtime.

    Step 0 of every daily notebook did the same thing: get the course package,
    check Python 3.12, install the pinned packages and select Java 17.
    """
    banner("Step 0 - Prepare the course code and the runtime")
    if not (workdir / "course.json").is_file():
        workdir.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "clone", "-q", COURSE_REPOSITORY, str(workdir)], check=True)
        subprocess.run(["git", "-C", str(workdir), "checkout", "-q", COURSE_COMMIT], check=True)
    if (workdir / "outputs/day01_bronze_success.json").exists():
        # A second run in the same folder would mix two projects' state.
        raise SystemExit(f"{workdir} already holds a full run. Use --workdir with a new folder.")

    sys.path.insert(0, str(workdir / "src"))
    os.chdir(workdir)
    import runpy
    bootstrap = runpy.run_path(str(workdir / "scripts/bootstrap_colab.py"))
    environment = bootstrap["prepare"](install=install)
    os.environ["JAVA_HOME"] = environment["java_home"]
    show("python", environment.get("python"))
    show("java_home", environment["java_home"])
    show("packages", {k: v["observed"] for k, v in environment["packages"].items()})
    return workdir


# ---------------------------------------------------------------------------
# The pipeline
# ---------------------------------------------------------------------------
def run(root: Path) -> dict:
    # These imports only work after Step 0 put the course package on sys.path.
    from masar.runtime import start_spark
    from masar.workspace import (require_fixed_dataset, new_workspace,
                                 record_bronze_success, write_json)
    from masar.native_contracts import validate_stage_result

    source = root / "data/masar-small-v1"
    require_fixed_dataset(source)          # the synthetic sources must be unchanged
    work = new_workspace(root, "fullrun")  # one marked workspace for all 5 days
    show("workspace", str(work.relative_to(root)))

    def delta(relative: str):
        """Read a Delta table from the workspace (spark comes from the open session)."""
        return SPARK.read.format("delta").load(str(work / relative))

    @contextmanager
    def spark_session():
        """Each lab opens its own Spark session and always closes it,
        exactly like the notebook cells (start_spark ... finally spark.stop()).

        Why kafka=True for every lab: spark.stop() ends the session but NOT the
        Java process behind it, and Spark reads its package list (spark.jars.packages)
        only once, when that Java process first starts. In the notebooks Day 4 began
        in a fresh kernel, so asking for Kafka on Day 4 was enough. Here all five
        days share one process, so the Kafka connector must be requested at the very
        first start (the course's own integration runner does the same)."""
        global SPARK
        SPARK = start_spark(work, kafka=True)
        try:
            yield SPARK
        finally:
            SPARK.stop()
            SPARK = None

    metrics: dict[int, dict] = {}

    # ===================================================================
    # DAY 1 - Architecture and Bronze
    # ===================================================================
    banner("Day 1 / Lab 01 - Land the raw feeds in Bronze (Delta, append-only)")
    from masar.sources import load_sources, profile_sources
    from masar.bronze import ingest_feed, verify_bronze

    feeds = load_sources(source)
    profile = profile_sources(source)
    assert all(profile["checks"].values()), profile["checks"]
    write_json(work / "reports/source_inspection.json", profile)
    show("source rows", {name: len(rows) for name, rows in feeds.items()})

    # Business key = trip_id (a trip), not a delivery receipt.
    business_key = "trip_id"
    show("business key", business_key)
    show("distinct trip_id in source", len({r[business_key] for r in feeds["trips"]}))

    with spark_session():
        # Base delivery of all three feeds, then the SAME trips file delivered again.
        # Bronze keeps both deliveries; each row carries _batch_id, _source_file,
        # _source_sha256 and _ingested_at (provenance).
        for feed in ("trips", "drivers", "gps_events"):
            show("ingest", ingest_feed(SPARK, source, work, feed, "base_001"))
        show("ingest", ingest_feed(SPARK, source, work, "trips", "replay_002"))
        bronze = verify_bronze(SPARK, source, work)
        validate_stage_result("lab01_bronze", bronze)
        record_bronze_success(root, work)
        trips = delta("mini_lakehouse/bronze/trips")
        metrics[1] = {
            "bronze_trip_receipts": trips.count(),                          # 144 receipts
            "unique_trips": trips.select("trip_id").distinct().count(),     # 72 trips
            "drivers": bronze["counts"]["drivers"],
            "gps_events": bronze["counts"]["gps_events"],
        }
    show("Day 1 metrics", metrics[1])

    banner("Day 1 / Lab 02 - Cost model and scan benchmark")
    from masar.cost import cost_report
    from masar.benchmark import benchmark

    cost = cost_report()
    write_json(work / "reports/cost_model_result.json", cost)
    show("cost model (base)", cost["base"])
    with spark_session():
        scan = benchmark(SPARK, source, work, repetitions=4)
        validate_stage_result("lab02_scan", scan)
        show("scan aggregate", scan["expected_and_observed_aggregate"])

    # ===================================================================
    # DAY 2 - ELT and trusted Silver
    # ===================================================================
    banner("Day 2 / Lab 03a - Stage and validate typed tables")
    from masar.silver import run_staging_lab, run_incremental_lab

    with spark_session():
        staging = run_staging_lab(SPARK, source, work)
        validate_stage_result("lab03a_staging", staging)
        show("staging row counts", staging["counts"])

    banner("Day 2 / Lab 03b - Incremental Silver MERGE (late data, replay)")
    from pyspark.sql import functions as F

    with spark_session():
        silver_run = run_incremental_lab(SPARK, source, work)
        validate_stage_result("lab03b_silver", silver_run)
        silver = delta("mini_lakehouse/silver/trips")
        row = silver.agg(F.countDistinct("trip_id").alias("trips"),
                         F.sum("fare_sar").alias("total_fare")).first()
        metrics[2] = {
            "bronze_trip_receipts": delta("mini_lakehouse/bronze/trips").count(),  # 150
            "silver_trips": int(row["trips"]),                                    # 75
            "total_fare_sar": money(row["total_fare"]),                           # 1875.60
        }

    banner("Day 2 / dbt - source(), ref(), tests, freshness, incremental model")
    from masar.dbt_lab import run_dbt_lab

    dbt_report, dbt_path = run_dbt_lab(root)   # runs in its own Spark/dbt process
    assert dbt_report["status"] == "PASSED_DBT_NATIVE", dbt_report.get("error")
    for phase in dbt_report["phases"]:
        show(phase["phase"], {"rows": phase["rows"], "fare_sar": phase["total_fare_sar"]})
    metrics[2]["dbt_phase_rows"] = [phase["rows"] for phase in dbt_report["phases"]]
    show("Day 2 metrics", metrics[2])

    # ===================================================================
    # DAY 3 - Delta reliability and corrections
    # ===================================================================
    banner("Day 3 / Lab 04a - Correction with MERGE, history and time travel")
    from masar.delta_lab import run_transactions_lab, run_maintenance_lab
    print("  Note: Spark will log a 'CHECK constraint fare_nonnegative ... -5.00' error here.\n"
          "  That is the intended rejected-write test (a negative fare must be refused),\n"
          "  not a pipeline failure.", flush=True)

    with spark_session():
        transactions = run_transactions_lab(SPARK, source, work)
        validate_stage_result("lab04a_transactions", transactions)
        corrected = delta("mini_lakehouse/silver/trips")
        fare_t0001 = (corrected.where(F.col("trip_id") == "SYN_T0001")
                      .select("fare_sar").first()[0])
        total = corrected.agg(F.sum("fare_sar").alias("total")).first()["total"]
        metrics[3] = {
            "silver_trips": corrected.count(),         # still 75 trips
            "total_fare_sar": money(total),            # 1880.60 after the correction
            "corrected_fare_sar": money(fare_t0001),   # SYN_T0001 -> 23.00
        }

    banner("Day 3 / Lab 04b - Maintenance: RESTORE, VACUUM dry run, OPTIMIZE")
    with spark_session():
        maintenance = run_maintenance_lab(SPARK, source, work)
        validate_stage_result("lab04b_maintenance", maintenance)
        show("recovery", maintenance["recovery"])
    show("Day 3 metrics", metrics[3])

    # ===================================================================
    # DAY 4 - Streaming, quality and governance
    # ===================================================================
    banner("Day 4 / Lab 05 - Kafka -> Structured Streaming -> Delta (dedup by event_id)")
    from masar.kafka_local import start_kafka, stop_kafka
    from masar.streaming import run_stream_lab
    from masar.quality_gate import run_quality_lab

    show("kafka", start_kafka(root))
    try:
        with spark_session():
            stream = run_stream_lab(SPARK, source, work)
            validate_stage_result("lab05_streaming", stream)
            show("transport rows per phase", [p["transport_rows"] for p in stream["phases"]])
            show("unique event ids per phase", [p["unique_event_ids"] for p in stream["phases"]])
            metrics[4] = {
                "transport_receipts": stream["phases"][-1]["transport_rows"],   # 219
                "unique_events": stream["phases"][-1]["unique_event_ids"],     # 217
            }

        banner("Day 4 / Lab 06 - Great Expectations gate, quarantine, revalidation")
        with spark_session():
            quality = run_quality_lab(SPARK, source, work)
            validate_stage_result("lab06_quality", quality)
            approved = delta(quality["approved_table"])
            metrics[4].update(
                candidate_rows=delta(quality["candidate_table"]).count(),     # 82
                quarantined_rows=delta(quality["quarantine_table"]).count(),  # 7
                approved_rows=approved.count(),                               # 75
                total_fare_sar=money(approved.agg(F.sum("fare_sar")).first()[0]),
            )
    finally:
        show("kafka stopped", stop_kafka(root))
    show("Day 4 metrics", metrics[4])

    # ===================================================================
    # DAY 5 - Gold, AI/BI and final delivery
    # ===================================================================
    banner("Day 5 / Lab 07 - Build 8 products, fail a candidate on purpose, recover")
    from masar.serving import run_recovery_exercise, run_serving_lab, read_release

    with spark_session():
        release = run_recovery_exercise(SPARK, source, work)
        validate_stage_result("lab07_gold_recovery", release)
        show("checks", release["checks"])

    banner("Day 5 / Lab 08 - BI reconciliation, AI features, NULL future labels, exports")
    with spark_session():
        serving = run_serving_lab(SPARK, source, work)
        validate_stage_result("lab08_serving", serving)
        show("BI summary", serving["bi_summary"])
        _, tables = read_release(SPARK, work)
        facts = tables["bi.fact_trips"]
        labels = tables["ai.zone_hourly_labels"]
        show("AI feature example", tables["ai.zone_hourly_features"][0])
        show("future label example", labels[0])
        metrics[5] = {
            "table_counts": {name: len(rows) for name, rows in tables.items()},
            "trip_count": len(facts),
            "total_fare_sar": money(sum(Decimal(str(r["fare_sar"])) for r in facts)),
            "gps_events": sum(r["gps_event_count"] for r in facts),
            # Unknown is not zero: the future target must stay NULL / UNOBSERVED.
            "unobserved_labels": sum(r["label_status"] == "UNOBSERVED"
                                     and r["target_trip_count"] is None for r in labels),
        }
    show("Day 5 metrics", metrics[5])
    return {"workspace": work, "metrics": metrics}


def compare(root: Path, metrics: dict[int, dict]) -> dict:
    """Compare each day's observed metrics with the course reference values."""
    banner("Final check - observed results vs expected/day0N.json")
    days = {}
    for day in range(1, 6):
        expected = json.loads((root / f"expected/day0{day}.json").read_text())["metrics"]
        observed = metrics.get(day, {})
        rows = {key: {"expected": value, "observed": observed.get(key),
                      "match": observed.get(key) == value} for key, value in expected.items()}
        days[f"day0{day}"] = {"passed": all(r["match"] for r in rows.values()), "metrics": rows}
        for key, r in rows.items():
            mark = "OK " if r["match"] else "XX "
            print(f"  {mark} day0{day}  {key:<22} expected={r['expected']}  observed={r['observed']}")
    return days


SPARK = None  # the currently open Spark session (set by spark_session)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--workdir", type=Path, default=DEFAULT_WORKDIR)
    parser.add_argument("--no-install", action="store_true")
    args = parser.parse_args()

    root = prepare_course_code(args.workdir.resolve(), install=not args.no_install)
    started = datetime.now(timezone.utc).isoformat()
    result = run(root)
    days = compare(root, result["metrics"])
    passed = all(d["passed"] for d in days.values())

    summary = {
        "project": "Masar Mini-Lakehouse (SDA-DSC-214)",
        "scope": "FULL_PIPELINE_LABS_01_TO_08_ONE_PROCESS",
        "course_commit": COURSE_COMMIT,
        "workspace": str(result["workspace"].relative_to(root)),
        "started_at_utc": started,
        "finished_at_utc": datetime.now(timezone.utc).isoformat(),
        "elapsed_minutes": round((time.monotonic() - STARTED) / 60, 1),
        "all_days_match_expected": passed,
        "days": days,
    }
    target = root / "outputs/full_pipeline_summary.json"
    target.write_text(json.dumps(summary, indent=2, ensure_ascii=False, default=str) + "\n",
                      encoding="utf-8")
    banner("ALL FIVE DAYS MATCH THE REFERENCE" if passed else "SOME VALUES DIFFER - see above")
    print(f"  Summary saved to: {target}")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
