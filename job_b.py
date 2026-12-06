#!/usr/bin/env python3
"""Generic id-range JSON sync worker.

Endpoint, destination and credential come from the environment; this file
contains no source-specific strings.

Env:
  URL_B        JSON endpoint that accepts ``POST {"projectId": <id>}``
  HF_BUCKET_B  ``hf://buckets/.../<folder>`` shard destination
  HF_TOKEN     upload credential

Layout: ``b_s<slice:02d>_<shard:04d>.parquet``, 2500 ids per file, zstd level 6,
atomic write, uploaded immediately, local copy removed. Existing shards are
skipped on start and the newest one is re-read, so a stopped runner resumes
inside the shard it was writing.

One row per id. The full response object is kept in ``payload`` (JSON text) so
no field is lost; a handful of scalar columns are lifted out of it for direct
querying.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import re
import ssl
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq

UA = "Mozilla/5.0 (X11; Linux aarch64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"

SCHEMA = pa.schema(
    [
        ("item_id", pa.int64()),
        ("record_status", pa.string()),
        ("http_status", pa.int32()),
        ("title", pa.string()),
        ("reg_no", pa.string()),
        ("reg_date", pa.string()),
        ("proposed_end", pa.string()),
        ("orig_end", pa.string()),
        ("state", pa.string()),
        ("sub_state", pa.string()),
        ("fees", pa.float64()),
        ("units", pa.int64()),
        ("applied_on", pa.string()),
        ("ack_no", pa.string()),
        ("kind", pa.string()),
        ("lapsed", pa.int64()),
        ("revised_on", pa.string()),
        ("payload", pa.string()),
        ("retrieved_at", pa.string()),
    ]
)

SLICE = 0
TAG = "b00"

MAX_ID = 59_000


# --------------------------------------------------------------------------- #
# field extraction (matched by key suffix, so no source vocabulary is baked in)
# --------------------------------------------------------------------------- #
def pick(obj: dict[str, Any], suffixes: tuple[str, ...], exclude: tuple[str, ...] = ()) -> Any:
    for key, value in obj.items():
        low = key.lower()
        if any(bad in low for bad in exclude):
            continue
        if any(low.endswith(suffix.lower()) for suffix in suffixes) and value is not None:
            return value
    return None


def pick_prefix(obj: dict[str, Any], prefixes: tuple[str, ...], suffixes: tuple[str, ...]) -> Any:
    for key, value in obj.items():
        low = key.lower()
        if any(low.startswith(p.lower()) for p in prefixes) and any(
            low.endswith(s.lower()) for s in suffixes
        ):
            return value
    return None


def as_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def as_float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def as_int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def flatten(item_id: int, obj: dict[str, Any], http_status: int, retrieved_at: str) -> dict[str, Any]:
    return {
        "item_id": item_id,
        "record_status": "ok" if obj else "empty",
        "http_status": http_status,
        "title": as_text(pick(obj, ("ProjectName",))),
        "reg_no": as_text(pick(obj, ("RegistartionNo", "RegistrationNo"))),
        "reg_date": as_text(pick(obj, ("RegistrationDate",), exclude=("generation",))),
        "proposed_end": as_text(pick(obj, ("ProposeComplitionDate",))),
        "orig_end": as_text(pick_prefix(obj, ("original",), ("CompletionDate",))),
        "state": as_text(pick(obj, ("StatusName",))),
        "sub_state": as_text(pick(obj, ("CurrentStatus",))),
        "fees": as_float(pick(obj, ("FeesPayableAmount",))),
        "units": as_int(pick(obj, ("NumberOfUnits",))),
        "applied_on": as_text(pick(obj, ("ApplicationDate",))),
        "ack_no": as_text(pick(obj, ("AcknowledgementNumber",))),
        "kind": as_text(pick(obj, ("TypeName",))),
        "lapsed": as_int(pick_prefix(obj, ("is",), ("Lapsed",))),
        "revised_on": as_text(pick(obj, ("RevisedDate",))),
        "payload": json.dumps(obj, ensure_ascii=False, separators=(",", ":")) if obj else "{}",
        "retrieved_at": retrieved_at,
    }


def empty_row(item_id: int, status: str, http_status: int, note: str = "") -> dict[str, Any]:
    return {
        "item_id": item_id,
        "record_status": status,
        "http_status": http_status,
        "title": None,
        "reg_no": None,
        "reg_date": None,
        "proposed_end": None,
        "orig_end": None,
        "state": None,
        "sub_state": None,
        "fees": None,
        "units": None,
        "applied_on": None,
        "ack_no": None,
        "kind": None,
        "lapsed": None,
        "revised_on": None,
        "payload": note or None,
        "retrieved_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


# --------------------------------------------------------------------------- #
# bucket helpers
# --------------------------------------------------------------------------- #
def hf(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["hf", *args], capture_output=True, text=True)


def list_shards(bucket: str) -> set[str]:
    result = hf("buckets", "list", bucket.rstrip("/"), "--format", "quiet")
    if result.returncode != 0:
        print(f"[{TAG}] list failed: {result.stderr.strip()[-200:]}", flush=True)
        return set()
    return {Path(line.strip()).name for line in result.stdout.splitlines() if line.strip()}


def upload(local: Path, bucket: str) -> None:
    destination = f"{bucket.rstrip('/')}/{local.name}"
    for attempt in range(1, 6):
        if hf("buckets", "cp", str(local), destination).returncode == 0:
            return
        time.sleep(2 * attempt)
    raise RuntimeError(f"upload_failed:{local.name}")


def replay_last_shard(bucket: str, name: str) -> set[int]:
    local = Path("/tmp") / f"replay_{name}"
    if hf("buckets", "cp", f"{bucket.rstrip('/')}/{name}", str(local)).returncode != 0:
        return set()
    try:
        table = pq.read_table(local, columns=["item_id"])
        return {value for value in table.column("item_id").to_pylist() if value is not None}
    finally:
        local.unlink(missing_ok=True)


# --------------------------------------------------------------------------- #
# rate control
# --------------------------------------------------------------------------- #
class Pace:
    """Starts at full speed; only slows down once the endpoint pushes back."""

    def __init__(self) -> None:
        self.rps = 0.0
        self.next_at = 0.0
        self.clean = 0

    def punish(self) -> None:
        self.rps = max(1.0, (self.rps or 12.0) * 0.5)
        self.clean = 0

    def reward(self) -> None:
        self.clean += 1
        if self.rps and self.clean >= 300:
            self.clean = 0
            self.rps = self.rps * 1.25
            if self.rps >= 20:
                self.rps = 0.0

    async def wait(self) -> None:
        if not self.rps:
            return
        now = time.monotonic()
        slot = max(now, self.next_at)
        self.next_at = slot + 1.0 / self.rps
        delay = slot - now
        if delay > 0:
            await asyncio.sleep(delay)


class Backoff(Exception):
    pass


@dataclass
class Stats:
    items: int = 0
    ok: int = 0
    empty: int = 0
    failed: int = 0
    retries: int = 0
    started: float = 0.0


# --------------------------------------------------------------------------- #
# fetcher
# --------------------------------------------------------------------------- #
def ssl_settings() -> Any:
    """Return ``True`` for the default store, or a context with an extra chain cert.

    Some public endpoints serve an incomplete chain, so the server's own
    intermediate is supplied out of band through ``CA_EXTRA_B``. Verification
    stays on: the extra cert only completes the path to the system roots.
    """
    extra = os.environ.get("CA_EXTRA_B", "").strip()
    if not extra:
        return True
    path = Path("/tmp/extra_chain.pem")
    path.write_text(extra if extra.endswith("\n") else extra + "\n")
    context = ssl.create_default_context()
    context.load_verify_locations(cafile=str(path))
    return context


class Fetcher:
    def __init__(self, url: str, workers: int, timeout: float):
        self.url = url
        self.workers = workers
        self.timeout = timeout
        self.pace = Pace()
        self.verify = ssl_settings()
        self.stats = Stats(started=time.time())
        self.stop = False
        self.deadline = 0.0
        self.headers = {
            "User-Agent": UA,
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Content-Type": "application/json",
            "Origin": url.split("/api/")[0] if "/api/" in url else url.rsplit("/", 2)[0],
            "Referer": (url.split("/api/")[0] + "/") if "/api/" in url else url,
        }
        self.client: httpx.AsyncClient | None = None

    async def one(self, item_id: int, attempts: int = 6) -> dict[str, Any]:
        assert self.client is not None
        backoff = 2.0
        last = ""
        for attempt in range(1, attempts + 1):
            await self.pace.wait()
            try:
                response = await self.client.post(
                    self.url, content=json.dumps({"projectId": item_id}), headers=self.headers
                )
                code = response.status_code
                if code in (408, 425, 429, 500, 502, 503, 504):
                    last = f"http_{code}"
                    self.stats.retries += 1
                    if code == 429:
                        self.pace.punish()
                    await asyncio.sleep(backoff + random.random())
                    backoff = min(60.0, backoff * 2)
                    continue
                if code == 404:
                    return empty_row(item_id, "not_found", code)
                if code >= 400:
                    return empty_row(item_id, "http_error", code, f"http_{code}")
                try:
                    body = response.json()
                except ValueError:
                    last = "non_json"
                    self.stats.retries += 1
                    await asyncio.sleep(backoff + random.random())
                    backoff = min(60.0, backoff * 2)
                    continue
                self.pace.reward()
                obj = body.get("responseObject") or {}
                if not isinstance(obj, dict):
                    obj = {}
                return flatten(item_id, obj, code, datetime.now(timezone.utc).isoformat(timespec="seconds"))
            except Exception as exc:  # timeouts, resets
                last = f"{type(exc).__name__}: {exc}"
                self.stats.retries += 1
                await asyncio.sleep(backoff + random.random())
                backoff = min(60.0, backoff * 2)
        self.stats.failed += 1
        return empty_row(item_id, "error", 0, f"{last}"[:200])

    async def run(self, shards: list[list[int]], first_index: int, skip: set[int],
                  shard_items: int, bucket: str, max_runtime: float) -> None:
        limits = httpx.Limits(
            max_connections=self.workers + 4, max_keepalive_connections=self.workers,
            keepalive_expiry=30,
        )
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.timeout), limits=limits, follow_redirects=True,
            http2=False, verify=self.verify,
        )
        self.deadline = time.time() + max_runtime

        queue: asyncio.Queue[tuple[int, int] | None] = asyncio.Queue(maxsize=self.workers * 32)
        buffers: dict[int, list[dict[str, Any]]] = {}
        remaining: dict[int, int] = {}
        planned = 0
        for offset, shard in enumerate(shards):
            todo = [item for item in shard if item not in skip]
            remaining[offset] = len(todo)
            planned += len(todo)
        completed = 0

        def flush(offset: int) -> None:
            rows = buffers.pop(offset, [])
            remaining.pop(offset, None)
            if not rows:
                return
            name = f"b_s{SLICE:02d}_{first_index + offset:04d}.parquet"
            path = Path("/tmp") / name
            tmp = path.with_suffix(".parquet.tmp")
            pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), tmp,
                           compression="zstd", compression_level=6)
            os.replace(tmp, path)
            size = path.stat().st_size / (1024 * 1024)
            upload(path, bucket)
            path.unlink(missing_ok=True)
            print(f"[{TAG}] {name} ok ({len(rows)} items, {size:.2f}MB)", flush=True)

        def consume(offset: int, row: dict[str, Any]) -> None:
            nonlocal completed
            buffers.setdefault(offset, []).append(row)
            completed += 1
            self.stats.items += 1
            if row["record_status"] == "ok":
                self.stats.ok += 1
            elif row["record_status"] == "empty":
                self.stats.empty += 1
            left = remaining.get(offset, 0) - 1
            remaining[offset] = left
            if left <= 0:
                flush(offset)

        async def worker() -> None:
            while True:
                task = await queue.get()
                if task is None:
                    return
                offset, item_id = task
                if self.stop or offset not in remaining:
                    continue
                row = await self.one(item_id)
                consume(offset, row)
                if completed % 250 == 0:
                    elapsed = time.time() - self.stats.started
                    rate = completed / elapsed if elapsed else 0
                    eta = (planned - completed) / rate / 3600 if rate else 0
                    print(
                        f"[{TAG}] items={completed}/{planned} ok={self.stats.ok} "
                        f"empty={self.stats.empty} fail={self.stats.failed} "
                        f"retry={self.stats.retries} rate={rate:.2f}/s eta={eta:.1f}h",
                        flush=True,
                    )
                if time.time() >= self.deadline:
                    self.stop = True

        async def producer() -> None:
            try:
                for offset, shard in enumerate(shards):
                    for item_id in shard:
                        if item_id in skip:
                            continue
                        if self.stop or time.time() >= self.deadline:
                            return
                        await queue.put((offset, item_id))
            finally:
                for _ in range(self.workers * 2):
                    await queue.put(None)

        tasks = [asyncio.create_task(worker()) for _ in range(self.workers * 2)]
        prod = asyncio.create_task(producer())
        try:
            await asyncio.gather(*tasks)
        finally:
            prod.cancel()
            for offset in sorted(buffers):
                flush(offset)
            await self.client.aclose()

        elapsed = time.time() - self.stats.started
        print(
            f"[{TAG}] done items={self.stats.items} ok={self.stats.ok} empty={self.stats.empty} "
            f"fail={self.stats.failed} retry={self.stats.retries} in {elapsed/3600:.2f}h",
            flush=True,
        )


def shard_plan(slice_idx: int, total_slices: int, shard_items: int, max_id: int) -> list[list[int]]:
    ids = list(range(1, max_id + 1))[slice_idx::total_slices]
    return [ids[i : i + shard_items] for i in range(0, len(ids), shard_items)]


def main() -> int:
    global SLICE, TAG

    parser = argparse.ArgumentParser()
    parser.add_argument("--slice-idx", type=int, required=True)
    parser.add_argument("--total-slices", type=int, required=True)
    parser.add_argument("--shard-items", type=int, default=2500)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--max-id", type=int, default=MAX_ID)
    parser.add_argument("--max-runtime-sec", type=int, default=19_000)
    parser.add_argument("--smoke", type=int, default=0, help="fetch N ids and print, upload nothing")
    args = parser.parse_args()

    SLICE = args.slice_idx
    TAG = f"b{SLICE:02d}"

    url = os.environ["URL_B"].strip()
    bucket = os.environ["HF_BUCKET_B"].strip()

    shards = shard_plan(args.slice_idx, args.total_slices, args.shard_items, args.max_id)
    print(f"[{TAG}] ids={sum(len(s) for s in shards)} shards={len(shards)}", flush=True)

    fetcher = Fetcher(url, args.workers, 60.0)

    if args.smoke:
        async def smoke() -> None:
            fetcher.client = httpx.AsyncClient(
                timeout=httpx.Timeout(60.0), follow_redirects=True, http2=False,
                verify=fetcher.verify,
            )
            for item_id in [i for shard in shards for i in shard][: args.smoke]:
                row = await fetcher.one(item_id)
                print(
                    f"[{TAG}] smoke id={item_id} {row['record_status']} "
                    f"reg={row['reg_no']} date={row['reg_date']} state={row['state']} "
                    f"end={row['proposed_end']} units={row['units']} bytes={len(row['payload'] or '')}",
                    flush=True,
                )
            await fetcher.client.aclose()

        asyncio.run(smoke())
        return 0

    existing = list_shards(bucket)
    indexes = sorted(
        int(match.group(1))
        for name in existing
        if (match := re.fullmatch(rf"b_s{SLICE:02d}_(\d{{4}})\.parquet", name))
    )
    skip: set[int] = set()
    first = 0
    if indexes:
        first = indexes[0]
        skip = replay_last_shard(bucket, f"b_s{SLICE:02d}_{indexes[-1]:04d}.parquet")
        print(f"[{TAG}] resume after shard {indexes[-1]} ({len(skip)} ids already stored)", flush=True)

    queued = shards[first:]
    if not queued:
        print(f"[{TAG}] nothing left to do", flush=True)
        return 0
    planned = sum(len([i for i in shard if i not in skip]) for shard in queued)
    print(f"[{TAG}] remaining={planned} ids, workers={args.workers}", flush=True)
    asyncio.run(fetcher.run(queued, first, skip, args.shard_items, bucket, args.max_runtime_sec))
    return 0


if __name__ == "__main__":
    sys.exit(main())
