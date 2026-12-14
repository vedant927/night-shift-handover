import csv
import json
import os
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from multiprocessing import Process, Queue

DATA_DIR = os.path.join(os.path.dirname(__file__), "data")
CELLS_FILE = os.path.join(DATA_DIR, "cells.csv")
MAINT_FILE = os.path.join(DATA_DIR, "maintenance.csv")
KPI_FILE = os.path.join(DATA_DIR, "kpi_5min.csv")
OUTPUT_FILE = os.path.join(os.path.dirname(__file__), "output.json")


def parse_utc(ts_str: str) -> datetime:
    return datetime.fromisoformat(ts_str.replace("Z", "+00:00"))


def parse_ist_to_utc(ist_str: str) -> datetime:
    dt = datetime.strptime(ist_str.strip(), "%Y-%m-%d %H:%M")
    return dt.replace(tzinfo=timezone(timedelta(hours=5, minutes=30))).astimezone(timezone.utc)


def load_metadata():
    cells = {}
    with open(CELLS_FILE, mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            cells[row["cell_id"]] = {
                "cell_id": row["cell_id"],
                "site_id": row["site_id"],
                "cluster": row["cluster"],
                "vendor": row["vendor"],
                "band_mhz": int(row["band_mhz"]),
                "status": row["status"],
                "decommissioned_at": parse_utc(row["decommissioned_at"]) if row["decommissioned_at"] else None,
            }

    maint = defaultdict(list)
    with open(MAINT_FILE, mode="r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            maint[row["site_id"]].append({
                "ticket": row["ticket"],
                "site_id": row["site_id"],
                "activity": row["activity"],
                "start_utc": parse_ist_to_utc(row["start_ist"]),
                "end_utc": parse_ist_to_utc(row["end_ist"]),
            })
    return cells, maint


def worker_process(worker_id: int, in_queue: Queue, out_queue: Queue, cells_meta: dict, maint_meta: dict, config: dict):
    """
    Receives batches of raw CSV rows partitioned by site_id.
    Deduplicates (R1), computes traffic (R3), detects incidents (R4-R6),
    accumulates PRB (R7), and evaluates sleeping cells.
    """
    # dedup[(cell_id, ts_str)] = (ingest_seq, dl_bytes, prb_raw, rrc, drop, attempts, avail_sec)
    dedup = {}

    while True:
        batch = in_queue.get()
        if batch is None:
            break
        for row in batch:
            # row tuple: (ingest_seq, ts, cell_id, dl_bytes, prb_str, rrc, drop, attempts, avail_sec)
            key = (row[2], row[1])
            prev = dedup.get(key)
            if prev is None or row[0] > prev[0]:
                dedup[key] = (row[0], row[3], row[4], row[5], row[6], row[7], row[8])

    # Group deduplicated readings by cell_id
    by_cell = defaultdict(list)
    prb_sum = 0.0
    prb_count = 0

    for (cell_id, ts_str), vals in dedup.items():
        meta = cells_meta[cell_id]
        ts_dt = parse_utc(ts_str)
        prb_raw = vals[2]
        prb_pct = None
        if prb_raw != "":
            val = float(prb_raw)
            # Data dictionary fix: CHARLIE reports ratio 0..1; ALPHA & BRAVO report 0..100
            prb_pct = val * 100.0 if meta["vendor"] == "CHARLIE" else val
            prb_sum += prb_pct
            prb_count += 1

        by_cell[cell_id].append({
            "ts_str": ts_str,
            "ts_dt": ts_dt,
            "dl_bytes": vals[1],
            "prb_pct": prb_pct,
            "rrc": vals[3],
            "drop": vals[4],
            "attempts": vals[5],
            "avail_sec": vals[6],
        })

    total_bytes = 0
    cell_incidents = []
    sleeping_suspects = []
    heatmap_cells = {}

    day2_start = datetime(2026, 12, 8, 0, 0, tzinfo=timezone.utc)
    min_down_intervals = config.get("min_down_intervals", 2)

    for cell_id, readings in by_cell.items():
        readings.sort(key=lambda r: r["ts_dt"])
        meta = cells_meta[cell_id]

        prev_bytes = None
        down_run = []

        # Track Day 1 vs Day 2 metrics for sleeping cell detection
        d1_traffic, d2_traffic = 0, 0
        d1_rrc, d2_rrc = 0, 0
        d1_avail_intervals, d2_avail_intervals = 0, 0
        d2_zero_traffic_avail = 0

        # Hourly buckets (48 hours) for web console heatmap
        hourly_status = ["ok"] * 48
        epoch_start = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)

        for r in readings:
            # R3: Traffic delta
            if prev_bytes is None:
                vol = 0
            elif r["dl_bytes"] < prev_bytes:
                vol = r["dl_bytes"]  # Counter restart
            else:
                vol = r["dl_bytes"] - prev_bytes
            prev_bytes = r["dl_bytes"]
            total_bytes += vol

            hr_idx = int((r["ts_dt"] - epoch_start).total_seconds() // 3600)
            if 0 <= hr_idx < 48 and r["avail_sec"] == 0:
                hourly_status[hr_idx] = "down"

            # R4 & R5: Down runs
            if r["avail_sec"] == 0:
                if not down_run:
                    down_run = [r["ts_dt"]]
                elif r["ts_dt"] - down_run[-1] == timedelta(minutes=5):
                    down_run.append(r["ts_dt"])
                else:
                    if len(down_run) >= min_down_intervals:
                        cell_incidents.append({
                            "cell_id": cell_id,
                            "site_id": meta["site_id"],
                            "start_ts": down_run[0],
                            "end_ts": down_run[-1] + timedelta(minutes=5),
                        })
                    down_run = [r["ts_dt"]]
            else:
                if len(down_run) >= min_down_intervals:
                    cell_incidents.append({
                        "cell_id": cell_id,
                        "site_id": meta["site_id"],
                        "start_ts": down_run[0],
                        "end_ts": down_run[-1] + timedelta(minutes=5),
                    })
                down_run = []

            # Sleeping cell stats (exclude first interval of Day 1 where vol=0 by rule R3)
            if r["ts_dt"] < day2_start:
                if r["avail_sec"] == 300 and r["ts_dt"] > epoch_start:
                    d1_traffic += vol
                    d1_rrc += r["rrc"]
                    d1_avail_intervals += 1
            else:
                if r["avail_sec"] == 300:
                    d2_traffic += vol
                    d2_rrc += r["rrc"]
                    d2_avail_intervals += 1
                    if vol == 0 and r["rrc"] == 0:
                        d2_zero_traffic_avail += 1

        if len(down_run) >= min_down_intervals:
            cell_incidents.append({
                "cell_id": cell_id,
                "site_id": meta["site_id"],
                "start_ts": down_run[0],
                "end_ts": down_run[-1] + timedelta(minutes=5),
            })

        # Evaluate sleeping cell: active status, carried real traffic on Day 1,
        # remained available (avail_sec == 300) on Day 2, but dropped to near-zero traffic/users
        if meta["status"] == "active" and d1_avail_intervals > 200 and d2_avail_intervals > 200:
            d1_gb = d1_traffic / 1e9
            d2_gb = d2_traffic / 1e9
            if d1_gb > 5.0 and (d2_gb < 0.05 * d1_gb or d2_zero_traffic_avail >= 48):
                sleeping_suspects.append({
                    "cell_id": cell_id,
                    "site_id": meta["site_id"],
                    "vendor": meta["vendor"],
                    "band_mhz": meta["band_mhz"],
                    "day1_gb": round(d1_gb, 2),
                    "day2_gb": round(d2_gb, 2),
                    "day1_avg_rrc": round(d1_rrc / max(1, d1_avail_intervals), 2),
                    "day2_avg_rrc": round(d2_rrc / max(1, d2_avail_intervals), 2),
                    "zero_traffic_intervals_d2": d2_zero_traffic_avail,
                })
                for h in range(24, 48):
                    if hourly_status[h] == "ok":
                        hourly_status[h] = "sleeping"

        if meta["status"] == "decommissioned" and meta["decommissioned_at"]:
            d_hr = int((meta["decommissioned_at"] - epoch_start).total_seconds() // 3600)
            for h in range(max(0, d_hr), 48):
                hourly_status[h] = "decommissioned"

        heatmap_cells[cell_id] = {
            "site_id": meta["site_id"],
            "vendor": meta["vendor"],
            "status": meta["status"],
            "hours": hourly_status,
        }

    # Merge overlapping incidents per site (R5) and classify Planned vs Unplanned (R6)
    by_site = defaultdict(list)
    for inc in cell_incidents:
        by_site[inc["site_id"]].append(inc)

    site_incidents = []
    for site_id, incs in by_site.items():
        incs.sort(key=lambda x: (x["start_ts"], x["end_ts"]))
        merged = []
        for inc in incs:
            if not merged:
                merged.append({
                    "site_id": site_id,
                    "cells": [inc["cell_id"]],
                    "start_ts": inc["start_ts"],
                    "end_ts": inc["end_ts"],
                })
            else:
                last = merged[-1]
                if inc["start_ts"] < last["end_ts"]:
                    last["end_ts"] = max(last["end_ts"], inc["end_ts"])
                    if inc["cell_id"] not in last["cells"]:
                        last["cells"].append(inc["cell_id"])
                else:
                    merged.append({
                        "site_id": site_id,
                        "cells": [inc["cell_id"]],
                        "start_ts": inc["start_ts"],
                        "end_ts": inc["end_ts"],
                    })

        for m in merged:
            planned = False
            ticket = None
            for w in maint_meta.get(site_id, []):
                if m["start_ts"] >= w["start_utc"] and m["end_ts"] <= w["end_utc"]:
                    planned = True
                    ticket = w["ticket"]
                    break
            site_incidents.append({
                "site_id": m["site_id"],
                "cells": sorted(m["cells"]),
                "start_utc": m["start_ts"].isoformat(),
                "end_utc": m["end_ts"].isoformat(),
                "duration_min": int((m["end_ts"] - m["start_ts"]).total_seconds() // 60),
                "planned": planned,
                "ticket": ticket,
            })

    out_queue.put({
        "clean_count": len(dedup),
        "total_bytes": total_bytes,
        "prb_sum": prb_sum,
        "prb_count": prb_count,
        "site_incidents": site_incidents,
        "sleeping_suspects": sleeping_suspects,
        "heatmap_cells": heatmap_cells,
    })


def run_pipeline(num_workers: int = 4, config: dict = None):
    if config is None:
        config = {}
    cells_meta, maint_meta = load_metadata()

    # Deterministic site_id -> worker_id mapping
    unique_sites = sorted({c["site_id"] for c in cells_meta.values()})
    site_to_worker = {site: idx % num_workers for idx, site in enumerate(unique_sites)}

    in_queues = [Queue(maxsize=32) for _ in range(num_workers)]
    out_queue = Queue()

    workers = [
        Process(
            target=worker_process,
            args=(w, in_queues[w], out_queue, cells_meta, maint_meta, config),
        )
        for w in range(num_workers)
    ]

    t0 = time.perf_counter()
    for w in workers:
        w.start()

    # Stream kpi_5min.csv line-by-line without loading the file into memory
    buffers = [[] for _ in range(num_workers)]
    batch_size = 2000
    raw_rows = 0

    with open(KPI_FILE, mode="r", encoding="utf-8", buffering=1024 * 1024) as f:
        reader = csv.reader(f)
        header = next(reader)  # skip header
        for row in reader:
            raw_rows += 1
            cell_id = row[2]
            site_id = cells_meta[cell_id]["site_id"]
            w_idx = site_to_worker[site_id]
            buffers[w_idx].append((
                int(row[0]),       # ingest_seq
                row[1],            # ts
                cell_id,           # cell_id
                int(row[3]),       # dl_bytes_total
                row[4],            # prb_util (raw string)
                int(row[5]),       # rrc_conn
                int(row[6]),       # drop_calls
                int(row[7]),       # call_attempts
                int(row[8]),       # avail_sec
            ))
            if len(buffers[w_idx]) >= batch_size:
                in_queues[w_idx].put(buffers[w_idx])
                buffers[w_idx] = []

    for w_idx in range(num_workers):
        if buffers[w_idx]:
            in_queues[w_idx].put(buffers[w_idx])
        in_queues[w_idx].put(None)

    total_clean = 0
    total_bytes = 0
    prb_sum = 0.0
    prb_count = 0
    all_incidents = []
    all_sleeping = []
    all_heatmap = {}

    for _ in range(num_workers):
        res = out_queue.get()
        total_clean += res["clean_count"]
        total_bytes += res["total_bytes"]
        prb_sum += res["prb_sum"]
        prb_count += res["prb_count"]
        all_incidents.extend(res["site_incidents"])
        all_sleeping.extend(res["sleeping_suspects"])
        all_heatmap.update(res["heatmap_cells"])

    for w in workers:
        w.join()

    elapsed = time.perf_counter() - t0
    rows_per_sec = raw_rows / elapsed

    all_incidents.sort(key=lambda x: (x["start_utc"], x["site_id"]))
    all_sleeping.sort(key=lambda x: x["cell_id"])
    unplanned_count = sum(1 for i in all_incidents if not i["planned"])

    summary = {
        "metrics": {
            "raw_rows": raw_rows,
            "workers": num_workers,
            "elapsed_sec": round(elapsed, 3),
            "rows_per_sec": round(rows_per_sec, 1),
        },
        "answers": {
            "A1_clean_readings": total_clean,
            "A2_total_traffic_gb": round(total_bytes / 1_000_000_000, 2),
            "A3_unplanned_incidents": unplanned_count,
            "A4_mean_prb_pct": round(prb_sum / prb_count, 2),
            "A5_sleeping_cells": ",".join(s["cell_id"] for s in all_sleeping),
        },
        "incidents": all_incidents,
        "sleeping_cells": all_sleeping,
        "heatmap": all_heatmap,
    }
    return summary


if __name__ == "__main__":
    bench_only = "--bench" in sys.argv
    if bench_only:
        s1 = run_pipeline(num_workers=1)
        s4 = run_pipeline(num_workers=4)
        print(f"1 Worker : {s1['metrics']['rows_per_sec']} rows/sec ({s1['metrics']['elapsed_sec']}s)")
        print(f"4 Workers: {s4['metrics']['rows_per_sec']} rows/sec ({s4['metrics']['elapsed_sec']}s)")
        with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
            json.dump(s4, f, indent=2)
    else:
        s4 = run_pipeline(num_workers=4)
        with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
            json.dump(s4, f, indent=2)
        print(json.dumps(s4["answers"], indent=2))
        print(f"\nThroughput (4 workers): {s4['metrics']['rows_per_sec']} rows/sec in {s4['metrics']['elapsed_sec']}s")