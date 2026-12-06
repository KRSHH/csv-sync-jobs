#!/usr/bin/env python3
"""Id-range JSON detail worker.

The endpoint and destination arrive through environment variables, so no source
is named in this file.

Env:
  URL_E        base URL; the record for one id is ``<base>/<id>``
  HF_BUCKET_E  ``hf://buckets/.../<folder>`` shard destination
  HF_TOKEN     upload credential

Layout: ``e_b<block:06d>.parquet``, ``--shard-items`` ids per file, zstd 6,
written to ``.tmp`` and renamed before upload; the local copy is then dropped.

Block numbers are absolute id positions: block 0 covers ids
``1 .. shard_items``, block 1 the next span, and so on, so a shard name never
depends on which runner produced it or where a run started. ``--start-id`` /
``--end-id`` are aligned outward to whole blocks; slice ``k`` of ``n`` takes
the blocks whose number is ``k mod n``. The bucket is listed on start and every
finished block is skipped, which makes the sweep resumable and re-runnable at
any width.

One row per id. The whole response object is kept as ``payload`` (JSON text) so
no field is lost, and the scalars worth querying directly are lifted beside it.
An id that answers with an empty object is recorded as ``empty``; an id that
never answers is ``error``. No id is silently dropped.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import re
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

UA = (
    "Mozilla/5.0 (X11; Linux aarch64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

SCHEMA = pa.schema(
    [
        ("item_id", pa.int64()),
        ("record_status", pa.string()),
        ("http_status", pa.int32()),
        ("item_name", pa.string()),
        ("reg_no", pa.string()),
        ("ack_no", pa.string()),
        ("promoter_id", pa.int64()),
        ("promoter_name", pa.string()),
        ("promoter_type", pa.string()),
        ("promoter_mobile", pa.string()),
        ("promoter_email", pa.string()),
        ("approved_date", pa.string()),
        ("submitted_at", pa.string()),
        ("kind", pa.string()),
        ("payload", pa.string()),
        ("retrieved_at", pa.string()),
    ]
)

TAG = "e00"


# --------------------------------------------------------------------------- #
# bucket helpers
# --------------------------------------------------------------------------- #
def hf(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["hf", *args], capture_output=True, text=True)


def list_shards(bucket: str) -> set[int]:
    result = hf("buckets", "list", bucket.rstrip("/"), "--format", "quiet")
    if result.returncode != 0:
        print(f"[{TAG}] list failed: {result.stderr.strip()[-200:]}", flush=True)
        return set()
    done: set[int] = set()
    for line in result.stdout.splitlines():
        match = re.fullmatch(r"e_b(\d{6})\.parquet", Path(line.strip()).name)
        if match:
            done.add(int(match.group(1)))
    return done


def upload(local: Path, bucket: str) -> None:
    destination = f"{bucket.rstrip('/')}/{local.name}"
    for attempt in range(1, 6):
        if hf("buckets", "cp", str(local), destination).returncode == 0:
            return
        time.sleep(2 * attempt)
    raise RuntimeError(f"upload_failed:{local.name}")


# --------------------------------------------------------------------------- #
# rate control
# --------------------------------------------------------------------------- #
class Pace:
    def __init__(self) -> None:
        self.rps = 0.0
        self.next_at = 0.0
        self.clean = 0

    def punish(self) -> None:
        self.rps = max(0.5, (self.rps or 16.0) * 0.5)
        self.clean = 0

    def reward(self) -> None:
        self.clean += 1
        if self.rps and self.clean >= 250:
            self.clean = 0
            self.rps *= 1.15
            if self.rps >= 24:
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


@dataclass
class Stats:
    ids: int = 0
    ok: int = 0
    empty: int = 0
    failed: int = 0
    throttles: int = 0
    blocked: int = 0
    bytes: int = 0


class Stop(Exception):
    """The host is refusing this address; stop and keep what is written."""


# --------------------------------------------------------------------------- #
# parsing
# --------------------------------------------------------------------------- #
def _str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def row_for(item_id: int, status: int, body: Any, raw: str, url: str) -> dict[str, Any]:
    retrieved_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    data = body.get("data") if isinstance(body, dict) else None
    if not isinstance(data, dict) or not data:
        return {
            "item_id": item_id,
            "record_status": "empty",
            "http_status": status,
            "item_name": None,
            "reg_no": None,
            "ack_no": None,
            "promoter_id": None,
            "promoter_name": None,
            "promoter_type": None,
            "promoter_mobile": None,
            "promoter_email": None,
            "approved_date": None,
            "submitted_at": None,
            "kind": None,
            "payload": raw[:200_000],
            "retrieved_at": retrieved_at,
        }
    return {
        "item_id": item_id,
        "record_status": "ok",
        "http_status": status,
        "item_name": _str(data.get("projectName")),
        "reg_no": _str(data.get("projRegNo")),
        "ack_no": _str(data.get("projectAckNo")),
        "promoter_id": _int(data.get("promoterId")),
        "promoter_name": _str(data.get("promoterName")),
        "promoter_type": _str(data.get("promoterType")),
        "promoter_mobile": _str(data.get("promoterMobileNo")),
        "promoter_email": _str(data.get("promoterEmailId")),
        "approved_date": _str(data.get("approvedDate")),
        "submitted_at": _str(data.get("appSubmissionDate")),
        "kind": _str(data.get("projectType")),
        "payload": raw[:200_000],
        "retrieved_at": retrieved_at,
    }


def error_row(item_id: int, status: int, note: str, url: str) -> dict[str, Any]:
    return {
        "item_id": item_id,
        "record_status": "error" if status == 0 else f"http_{status}",
        "http_status": status,
        "item_name": None,
        "reg_no": None,
        "ack_no": None,
        "promoter_id": None,
        "promoter_name": None,
        "promoter_type": None,
        "promoter_mobile": None,
        "promoter_email": None,
        "approved_date": None,
        "submitted_at": None,
        "kind": None,
        "payload": note[:2_000],
        "retrieved_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


# --------------------------------------------------------------------------- #
# crawler
# --------------------------------------------------------------------------- #
class Worker:
    def __init__(self, base: str, workers: int, timeout: float):
        self.base = base.rstrip("/")
        self.workers = workers
        self.timeout = timeout
        self.pace = Pace()
        self.stats = Stats()
        self.stop = False
        self.blocked_streak = 0
        self.deadline = 0.0
        self.client: httpx.AsyncClient | None = None
        # One request holds a slot; a backoff sleep never does.
        self.slots = asyncio.Semaphore(workers)

    async def fetch(self, item_id: int) -> dict[str, Any]:
        assert self.client is not None
        url = f"{self.base}/{item_id}"
        backoff = 1.2
        last = "unknown"
        for attempt in range(1, 5):
            if time.time() >= self.deadline:
                raise Stop()
            await self.pace.wait()
            started = time.monotonic()
            try:
                async with self.slots:
                    response = await self.client.get(
                        url,
                        headers={
                            "User-Agent": UA,
                            "Accept": "application/json, text/plain, */*",
                            "Referer": self.base + "/",
                        },
                    )
                code = response.status_code
                self.stats.bytes += len(response.content)
                if code in (408, 425, 429, 500, 502, 503, 504):
                    self.stats.throttles += 1
                    self.pace.punish()
                    print(
                        f"[{TAG}] id={item_id} attempt={attempt} http={code} "
                        f"in {time.monotonic()-started:.1f}s -> backoff",
                        flush=True,
                    )
                    await asyncio.sleep(backoff + random.random())
                    backoff = min(20.0, backoff * 1.8)
                    last = f"http {code}"
                    continue
                if code in (401, 403, 407, 451):
                    self.blocked_streak += 1
                    self.stats.blocked += 1
                    print(
                        f"[{TAG}] id={item_id} attempt={attempt} http={code} "
                        f"in {time.monotonic()-started:.1f}s -> refused",
                        flush=True,
                    )
                    if self.blocked_streak >= 8:
                        raise Stop()
                    await asyncio.sleep(backoff + random.random())
                    backoff = min(20.0, backoff * 1.8)
                    last = f"http {code}"
                    continue
                self.blocked_streak = 0
                if code >= 400:
                    self.stats.failed += 1
                    return error_row(item_id, code, f"http {code}", url)
                self.pace.reward()
                raw = response.text
                try:
                    body = json.loads(raw)
                except ValueError:
                    self.stats.failed += 1
                    return error_row(item_id, code, "unparsable: " + raw[:300], url)
                row = row_for(item_id, code, body, raw, url)
                if row["record_status"] == "empty":
                    self.stats.empty += 1
                else:
                    self.stats.ok += 1
                return row
            except Stop:
                raise
            except Exception as exc:
                last = type(exc).__name__
                print(
                    f"[{TAG}] id={item_id} attempt={attempt} {last} "
                    f"in {time.monotonic()-started:.1f}s",
                    flush=True,
                )
                await asyncio.sleep(backoff + random.random())
                backoff = min(20.0, backoff * 1.8)
        self.stats.failed += 1
        return error_row(item_id, 0, last, url)

    async def run(self, blocks: list[tuple[int, list[int]]], bucket: str, max_runtime: float) -> None:
        limits = httpx.Limits(
            max_connections=self.workers + 8,
            max_keepalive_connections=self.workers,
            keepalive_expiry=30,
        )
        # IPv4 only: the host publishes an unreachable AAAA, and a stalled AAAA
        # attempt costs a full timeout per request before IPv4 is even tried.
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.timeout),
            transport=httpx.AsyncHTTPTransport(local_address="0.0.0.0", limits=limits),
            follow_redirects=True,
            http2=False,
        )
        self.deadline = time.time() + max_runtime
        started = time.time()
        planned = sum(len(ids) for _, ids in blocks)
        print(f"[{TAG}] blocks={len(blocks)} ids={planned} workers={self.workers}", flush=True)
        written = 0

        async def bound(item_id: int) -> dict[str, Any]:
            return await self.fetch(item_id)

        for block_no, ids in blocks:
            if self.stop or time.time() >= self.deadline:
                break
            tasks = [asyncio.create_task(bound(item_id)) for item_id in ids]
            rows: list[dict[str, Any]] = []
            complete = True
            try:
                for coro in asyncio.as_completed(tasks):
                    rows.append(await coro)
            except Stop:
                self.stop = True
                complete = False
            except Exception as exc:
                print(f"[{TAG}] block {block_no} aborted: {type(exc).__name__}", flush=True)
                complete = False
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

            if self.stop or not complete:
                print(f"[{TAG}] block {block_no} discarded (incomplete)", flush=True)
                break

            rows.sort(key=lambda row: row["item_id"])
            self.stats.ids += len(ids)
            name = f"e_b{block_no:06d}.parquet"
            path = Path("/tmp") / name
            tmp = path.with_suffix(".parquet.tmp")
            pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), tmp,
                           compression="zstd", compression_level=6)
            os.replace(tmp, path)
            size = path.stat().st_size / (1024 * 1024)
            upload(path, bucket)
            path.unlink(missing_ok=True)
            written += 1
            elapsed = time.time() - started
            print(
                f"[{TAG}] {name} ok ({len(rows)} rows, {size:.2f}MB) "
                f"ok={self.stats.ok} empty={self.stats.empty} "
                f"rate={self.stats.ids/elapsed:.1f}/s",
                flush=True,
            )

        await self.client.aclose()
        elapsed = time.time() - started
        print(
            f"[{TAG}] done blocks={written} ids={self.stats.ids} ok={self.stats.ok} "
            f"empty={self.stats.empty} failed={self.stats.failed} "
            f"throttle={self.stats.throttles} blocked={self.stats.blocked} "
            f"mb_in={self.stats.bytes/1e6:.1f} in {elapsed/60:.1f}m"
            + (" (stopped)" if self.stop else ""),
            flush=True,
        )


# --------------------------------------------------------------------------- #
# plan
# --------------------------------------------------------------------------- #
def plan(total: int, start: int, end: int, shard: int, slices: int, index: int) -> list[tuple[int, list[int]]]:
    start = max(1, start // shard * shard + 1 if start % shard else start)
    end = min(total, -(-end // shard) * shard) if 0 < end < total else total
    if end < start:
        return []
    first = (start - 1) // shard
    last = (end - 1) // shard
    out: list[tuple[int, list[int]]] = []
    for block in range(first, last + 1):
        if block % slices != index:
            continue
        lo = block * shard + 1
        hi = min(total, lo + shard - 1)
        out.append((block, list(range(lo, hi + 1))))
    return out


async def smoke(base: str, args: argparse.Namespace) -> int:
    worker = Worker(base, 1, args.timeout)
    worker.client = httpx.AsyncClient(
        timeout=httpx.Timeout(args.timeout),
        transport=httpx.AsyncHTTPTransport(local_address="0.0.0.0"),
        follow_redirects=True,
    )
    worker.deadline = time.time() + 600
    blocks = plan(args.end_id or 100_000, args.start_id or 1, args.end_id or 100_000,
                  1, 1, 0)
    picks: list[int] = []
    for _, ids in blocks:
        picks.extend(ids)
    picks = picks[: args.smoke]
    filled = 0
    misses = 0
    for item_id in picks:
        row = await worker.fetch(item_id)
        if row["record_status"].startswith("error") or row["http_status"] == 0:
            misses += 1
            if filled == 0 and misses >= 3:
                print(f"[{TAG}] smoke: three unreachable ids in a row, stopping early",
                      flush=True)
                break
        else:
            misses = 0
        if row["record_status"] == "ok":
            filled += 1
            print(
                f"[{TAG}] smoke {item_id} ok kind={row['kind']!r} name={row['item_name']!r} "
                f"promoter={row['promoter_name']!r} approved={row['approved_date']}",
                flush=True,
            )
        else:
            print(f"[{TAG}] smoke {item_id} {row['record_status']} http={row['http_status']}",
                  flush=True)
    await worker.client.aclose()
    print(
        f"[{TAG}] SMOKE verdict ok={filled > 0} tried={len(picks)} filled={filled} "
        f"empty={worker.stats.empty} failed={worker.stats.failed} blocked={worker.stats.blocked}",
        flush=True,
    )
    return 0 if filled > 0 else 2


def main() -> int:
    global TAG

    parser = argparse.ArgumentParser()
    parser.add_argument("--slice-idx", type=int, default=0)
    parser.add_argument("--total-slices", type=int, default=1)
    parser.add_argument("--max-id", type=int, default=40_000)
    parser.add_argument("--start-id", type=int, default=1)
    parser.add_argument("--end-id", type=int, default=0, help="0 = --max-id")
    parser.add_argument("--shard-items", type=int, default=500)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--timeout", type=float, default=45.0)
    parser.add_argument("--max-runtime-sec", type=int, default=19_000)
    parser.add_argument("--smoke", type=int, default=0)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    TAG = f"e{args.slice_idx:02d}"
    for name in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"):
        if not os.environ.get(name, "").strip():
            os.environ.pop(name, None)
    base = os.environ["URL_E"].strip()
    bucket = os.environ["HF_BUCKET_E"].strip()

    if args.smoke:
        return asyncio.run(smoke(base, args))

    total = args.max_id
    end = args.end_id if args.end_id > 0 else total
    done = list_shards(bucket)
    blocks = plan(total, args.start_id, end, args.shard_items, args.total_slices, args.slice_idx)
    todo = [(no, ids) for no, ids in blocks if no not in done]
    print(
        f"[{TAG}] stored={len(done)} range=[{args.start_id},{end}) blocks={len(blocks)} "
        f"todo={len(todo)} ids={sum(len(i) for _, i in todo)}",
        flush=True,
    )
    if not todo:
        print(f"[{TAG}] nothing left to do", flush=True)
        return 0
    if args.dry_run:
        for no, ids in todo:
            print(f"[{TAG}] dry-run block={no} ids={ids[0]}..{ids[-1]}", flush=True)
        return 0

    worker = Worker(base, args.workers, args.timeout)
    asyncio.run(worker.run(todo, bucket, args.max_runtime_sec))
    return 0


if __name__ == "__main__":
    sys.exit(main())
