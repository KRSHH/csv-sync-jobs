#!/usr/bin/env python3
"""Generic chunked CSV-to-Parquet sync worker (all config via env vars)."""
from __future__ import annotations

import argparse
import concurrent.futures
import csv
import io
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq


def fetch_page(
    client: httpx.Client,
    url: str,
    api_key: str,
    offset: int,
    limit: int,
    extra: dict[str, str],
    max_retries: int = 8,
) -> tuple[int, list[dict[str, Any]]]:
    params = {"api-key": api_key, "format": "csv", "limit": str(limit), "offset": str(offset), **extra}
    backoff = 2.0
    for attempt in range(1, max_retries + 1):
        try:
            r = client.get(url, params=params, timeout=120.0)
            if r.status_code == 200:
                recs = list(csv.DictReader(io.StringIO(r.text)))
                if len(recs) < limit and attempt < max_retries:
                    time.sleep(backoff)
                    backoff = min(backoff * 2, 30.0)
                    continue
                return offset, recs
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
                continue
            raise RuntimeError(f"http_{r.status_code}")
        except (httpx.TimeoutException, httpx.TransportError, csv.Error):
            if attempt == max_retries:
                raise RuntimeError(f"exhausted_offset_{offset}")
            time.sleep(backoff)
            backoff = min(backoff * 2, 30.0)
    raise RuntimeError(f"exhausted_offset_{offset}")


def list_remote_files(bucket_dst: str) -> set[str]:
    res = subprocess.run(["hf", "buckets", "list", bucket_dst, "--format", "quiet"], capture_output=True, text=True)
    if res.returncode != 0:
        return set()
    return {Path(line.strip()).name for line in res.stdout.splitlines() if line.strip()}


def upload_shard(local_path: Path, bucket_dst: str) -> None:
    dst = f"{bucket_dst.rstrip('/')}/{local_path.name}"
    for attempt in range(1, 6):
        res = subprocess.run(["hf", "buckets", "cp", str(local_path), dst], capture_output=True, text=True)
        if res.returncode == 0:
            return
        time.sleep(3 * attempt)
    raise RuntimeError(f"upload_failed_{local_path.name}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--slice-idx", type=int, required=True)
    ap.add_argument("--total-slices", type=int, required=True)
    ap.add_argument("--start-offset", type=int, required=True)
    ap.add_argument("--end-offset", type=int, required=True)
    ap.add_argument("--shard-rows", type=int, default=100_000)
    ap.add_argument("--workers", type=int, default=12)
    ap.add_argument("--limit", type=int, default=1000)
    ap.add_argument("--max-runtime-sec", type=int, default=18_600)
    args = ap.parse_args()

    url = os.environ["TARGET_URL"].strip()
    api_key = os.environ["API_KEY"].strip()
    bucket_dst = os.environ["HF_BUCKET"].strip()
    extra = json.loads(os.environ.get("EXTRA_PARAMS", "{}") or "{}")

    span = args.end_offset - args.start_offset
    chunk_per_slice = ((span // args.total_slices) // args.shard_rows + 1) * args.shard_rows
    my_start = args.start_offset + args.slice_idx * chunk_per_slice
    my_end = min(args.end_offset, my_start + chunk_per_slice)
    if my_start >= my_end:
        print(f"[s{args.slice_idx:02d}] empty range; done", flush=True)
        return 0

    existing = list_remote_files(bucket_dst)
    work_dir = Path("/tmp/work_shards")
    work_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    pages_per_shard = max(1, args.shard_rows // args.limit)
    done_shards = 0
    skipped_shards = 0

    limits = httpx.Limits(max_connections=args.workers + 8, max_keepalive_connections=args.workers + 8)
    with httpx.Client(http2=False, limits=limits, headers={"User-Agent": "batch-sync/1.0"}) as client:
        off = my_start
        while off < my_end:
            if time.time() - t0 > args.max_runtime_sec:
                print(f"[s{args.slice_idx:02d}] time budget reached; stopping cleanly", flush=True)
                break
            shard_name = f"shard_{off:09d}.parquet"
            if shard_name in existing:
                skipped_shards += 1
                off += args.shard_rows
                continue

            t_shard = time.time()
            offsets = [off + i * args.limit for i in range(pages_per_shard) if off + i * args.limit < my_end]
            page_map: dict[int, list[dict[str, Any]]] = {}
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
                futs = {pool.submit(fetch_page, client, url, api_key, o, args.limit, extra): o for o in offsets}
                for fut in concurrent.futures.as_completed(futs):
                    o, recs = fut.result()
                    page_map[o] = recs

            rows: list[dict[str, Any]] = []
            for o in offsets:
                recs = page_map.get(o, [])
                if not recs:
                    break
                rows.extend(recs)
            if not rows:
                print(f"[s{args.slice_idx:02d}] eof at {off}", flush=True)
                break

            cols = list(rows[0].keys())
            schema = pa.schema([(c, pa.string()) for c in cols])
            table = pa.Table.from_pydict(
                {c: [None if r.get(c) is None else str(r.get(c)) for r in rows] for c in cols},
                schema=schema,
            )
            local_path = work_dir / shard_name
            pq.write_table(table, local_path, compression="zstd", compression_level=6)
            mb = local_path.stat().st_size / (1024 * 1024)
            upload_shard(local_path, bucket_dst)
            local_path.unlink(missing_ok=True)
            done_shards += 1
            print(f"[s{args.slice_idx:02d}] {shard_name} ok ({len(rows)} rows, {mb:.2f}MB, {time.time()-t_shard:.1f}s)", flush=True)
            off += args.shard_rows

    print(f"[s{args.slice_idx:02d}] complete: uploaded={done_shards}, skipped={skipped_shards}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
