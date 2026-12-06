#!/usr/bin/env python3
"""Single-request HTML link worker: item id -> people linked to it.

The endpoint, the queue and the destination all arrive through environment
variables, so no source is named in this file.

Env:
  URL_D        base URL; the page for one item is ``<base>/<item_id>``
  QUEUE_D      ``hf://buckets/.../<file>.txt.gz``, one record per line:
               ``<item_id>`` or ``<item_id>\\t<priority>``
  HF_BUCKET_D  ``hf://buckets/.../<folder>`` shard destination
  HF_TOKEN     download/upload credential

Layout: ``d_b<block:06d>.parquet``, ``--shard-items`` items per file, zstd 6,
written to ``.tmp`` and renamed before upload; the local copy is then dropped.

Block numbers are global queue positions: block 0 covers items ``0 .. shard-1``
of the whole queue, block 1 the next span, and so on. A shard name therefore
never depends on which runner wrote it or where the run started, so two waves
with different ranges or slice counts share one key space and never duplicate
a block.

Resume: the bucket is listed on start and every finished block is skipped.
``--start-idx`` / ``--end-idx`` are aligned outward to whole blocks. Slice
``k`` of ``n`` takes the blocks whose number is ``k mod n``.

One row per (item, person), plus a single row with a null person for items that
yield nobody, so every item in the range is accounted for.

Throttling: the host answers a burst with 429. There is deliberately no global
rate gate: the host's own token bucket is the ceiling, and each rejected item is
retried with jittered exponential backoff while the other workers keep the pipe
full. A 403/451 streak stops the run cleanly; finished shards stay valid and a
rerun resumes where it left off.
"""
from __future__ import annotations

import argparse
import asyncio
import gzip
import html as htmllib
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
        ("item_id", pa.string()),
        ("item_name", pa.string()),
        ("item_status", pa.string()),
        ("priority", pa.int32()),
        ("http_status", pa.int32()),
        ("person_id", pa.string()),
        ("person_name", pa.string()),
        ("appointment_date", pa.string()),
        ("person_status", pa.string()),
        ("source_url", pa.string()),
        ("retrieved_at", pa.string()),
    ]
)

TAG = "d00"

# Two independent surfaces on the same page: a Next.js flight payload and an
# ordinary table of links. Both must be used; either can be absent.
PERSON_ESC = re.compile(r'\\"din\\":\\"(\d{8})\\"')
PERSON_HREF = re.compile(r'href="[^"]*-din-(\d{8})"', re.I)
PROMOTERS = re.compile(r'\\"promoters\\":\s*\[', re.I)
OBJECT = re.compile(r"\{[^{}]*\}")
ROW = re.compile(r"<tr[^>]*>(.*?)</tr>", re.S | re.I)
CELL = re.compile(r"<td[^>]*>(.*?)</td>", re.S | re.I)
TAGS = re.compile(r"<[^>]+>")
TITLE = re.compile(r"<title[^>]*>(.*?)</title>", re.S | re.I)
H1 = re.compile(r"<h1[^>]*>(.*?)</h1>", re.S | re.I)
ISO_DATE = re.compile(r"\b(\d{4}-\d{2}-\d{2})\b")
DMY_DATE = re.compile(r"\b(\d{2})[-/](\d{2})[-/](\d{4})\b")
TITLE_TAIL = re.compile(
    r"\s*[|\-–]\s*(?:company|overview|profile|details|information).*$", re.I
)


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
        name = Path(line.strip()).name
        match = re.fullmatch(r"d_b(\d{6})\.parquet", name)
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


def load_queue(queue_uri: str) -> list[tuple[str, int]]:
    local = Path("/tmp/queue_d.txt.gz")
    for attempt in range(1, 6):
        result = hf("buckets", "cp", queue_uri, str(local))
        if result.returncode == 0 and local.exists() and local.stat().st_size:
            break
        time.sleep(2 * attempt)
    else:
        raise SystemExit("queue_download_failed")
    rows: list[tuple[str, int]] = []
    with gzip.open(local, "rt", encoding="utf-8", errors="replace") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            parts = line.split("\t")
            item_id = parts[0].strip()
            if not item_id:
                continue
            try:
                priority = int(parts[1]) if len(parts) > 1 and parts[1].strip() else -99
            except ValueError:
                priority = -99
            rows.append((item_id, priority))
    local.unlink(missing_ok=True)
    print(f"[{TAG}] queue items={len(rows)}", flush=True)
    return rows


# --------------------------------------------------------------------------- #
# parsing
# --------------------------------------------------------------------------- #
def _text(fragment: str) -> str:
    return re.sub(r"\s+", " ", htmllib.unescape(TAGS.sub(" ", fragment))).strip(" |\u00a0")


def _date(raw: str) -> str:
    text = raw or ""
    match = ISO_DATE.search(text)
    if match:
        return match.group(1)
    match = DMY_DATE.search(text)
    if match:
        day, month, year = match.groups()
        return f"{year}-{month}-{day}"
    return ""


def _item_name(body: str) -> str:
    for pattern in (H1, TITLE):
        match = pattern.search(body)
        if match:
            name = _text(match.group(1))
            name = TITLE_TAIL.sub("", name).split(" | ")[0].strip()
            if name:
                return name
    return ""


def _flight_people(body: str) -> list[dict[str, str]]:
    """Read the escaped flight payload: one flat object per linked person."""
    people: list[dict[str, str]] = []
    for match in PROMOTERS.finditer(body):
        start = match.end() - 1
        depth = 0
        end = -1
        for index in range(start, min(len(body), start + 500_000)):
            char = body[index]
            if char == "[":
                depth += 1
            elif char == "]":
                depth -= 1
                if depth == 0:
                    end = index
                    break
        if end < 0:
            continue
        block = body[start : end + 1]
        for obj in OBJECT.findall(block):
            def field(key: str) -> str:
                found = re.search(r'\\"' + key + r'\\":\\"([^"\\]*)\\"', obj)
                return found.group(1).strip() if found else ""

            person_id = field("din")
            if not re.fullmatch(r"\d{8}", person_id):
                continue
            people.append(
                {
                    "person_id": person_id,
                    "person_name": field("name"),
                    "appointment_date": _date(field("begin_date")),
                    "person_status": field("status"),
                }
            )
    return people


def _table_people(body: str) -> list[dict[str, str]]:
    """Read the visible table: the identifier is in the person link."""
    people: list[dict[str, str]] = []
    for row in ROW.findall(body):
        if "-din-" not in row.lower():
            continue
        cells = CELL.findall(row)
        if not cells:
            continue
        ids = PERSON_HREF.findall(row)
        if not ids:
            continue
        person_id = ids[0]
        name = ""
        for cell in cells[:2]:
            candidate = _text(cell)
            candidate = re.sub(r"\b\d{8}\b", " ", candidate).strip(" -|,")
            if len(candidate) > 2 and not candidate.isdigit():
                name = candidate
                break
        date = ""
        for cell in cells[1:]:
            date = _date(_text(cell))
            if date:
                break
        people.append(
            {
                "person_id": person_id,
                "person_name": name,
                "appointment_date": date,
                "person_status": "",
            }
        )
    return people


def parse_page(body: str) -> tuple[str, list[dict[str, str]]]:
    """Merge both surfaces; the flight payload wins where they disagree."""
    name = _item_name(body)
    merged: dict[str, dict[str, str]] = {}
    for person in _flight_people(body) + _table_people(body):
        person_id = person["person_id"]
        if not re.fullmatch(r"\d{8}", person_id):
            continue
        current = merged.get(person_id)
        if current is None:
            merged[person_id] = person
            continue
        for key, value in person.items():
            if value and not current.get(key):
                current[key] = value
    people = list(merged.values())
    if not people:
        # Last resort: a bare identifier anywhere on the page still counts.
        for person_id in sorted(set(PERSON_ESC.findall(body))):
            people.append(
                {
                    "person_id": person_id,
                    "person_name": "",
                    "appointment_date": "",
                    "person_status": "",
                }
            )
    return name, people


# --------------------------------------------------------------------------- #
# rate control
# --------------------------------------------------------------------------- #
@dataclass
class Stats:
    items: int = 0
    people: int = 0
    ok: int = 0
    missing: int = 0
    failed: int = 0
    throttles: int = 0
    blocked: int = 0
    bytes: int = 0


class Stop(Exception):
    """The run must stop: the host is refusing this address."""


# --------------------------------------------------------------------------- #
# crawler
# --------------------------------------------------------------------------- #
class Worker:
    def __init__(self, base: str, workers: int, timeout: float):
        self.base = base.rstrip("/")
        self.workers = workers
        self.timeout = timeout
        self.stats = Stats()
        self.stop = False
        self.blocked_streak = 0
        self.deadline = 0.0
        self.client: httpx.AsyncClient | None = None
        # Held for one request only, never across a backoff sleep: a throttled
        # item must not occupy a slot that another item could use right now.
        self.slots = asyncio.Semaphore(workers)

    def headers(self) -> dict[str, str]:
        return {
            "User-Agent": UA,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": self.base + "/",
            "Upgrade-Insecure-Requests": "1",
        }

    async def fetch(self, item_id: str) -> tuple[int, str]:
        """Status plus body. 404 is a real answer, not a failure."""
        assert self.client is not None
        url = f"{self.base}/{item_id}"
        last = "unknown"
        backoff = 1.5
        for attempt in range(7):
            if time.time() >= self.deadline:
                raise Stop()
            try:
                async with self.slots:
                    response = await self.client.get(url, headers=self.headers())
                code = response.status_code
                self.stats.bytes += len(response.content)
                if code in (408, 425, 429, 500, 502, 503, 504):
                    self.stats.throttles += 1
                    await asyncio.sleep(backoff * 0.5 + random.random())
                    backoff = min(20.0, backoff * 1.45)
                    last = f"http {code}"
                    continue
                if code in (401, 403, 407, 451):
                    self.blocked_streak += 1
                    self.stats.blocked += 1
                    if self.blocked_streak >= 8:
                        raise Stop()
                    await asyncio.sleep(backoff * 0.5 + random.random())
                    backoff = min(20.0, backoff * 1.45)
                    last = f"http {code}"
                    continue
                self.blocked_streak = 0
                if code == 404:
                    return 404, ""
                if code >= 400:
                    last = f"http {code}"
                    await asyncio.sleep(backoff * 0.5 + random.random())
                    backoff = min(20.0, backoff * 1.45)
                    continue
                return code, response.text
            except Stop:
                raise
            except Exception as exc:
                last = f"{type(exc).__name__}"
                await asyncio.sleep(backoff + random.random())
                backoff = min(20.0, backoff * 1.7)
        raise RuntimeError(last)

    async def one(self, item_id: str, priority: int) -> list[dict[str, Any]]:
        url = f"{self.base}/{item_id}"
        retrieved_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        try:
            status, body = await self.fetch(item_id)
        except Stop:
            raise
        except Exception as exc:
            self.stats.failed += 1
            return [_solo(item_id, priority, "error", 0, url, retrieved_at, str(exc)[:160])]
        if status == 404 or not body:
            self.stats.missing += 1
            return [_solo(item_id, priority, "missing", status, url, retrieved_at)]
        name, people = parse_page(body)
        if not people:
            self.stats.missing += 1
            return [_solo(item_id, priority, "no_people", status, url, retrieved_at, name)]
        self.stats.ok += 1
        self.stats.people += len(people)
        return [
            {
                "item_id": item_id,
                "item_name": name or None,
                "item_status": "ok",
                "priority": priority,
                "http_status": status,
                "person_id": person["person_id"],
                "person_name": person["person_name"] or None,
                "appointment_date": person["appointment_date"] or None,
                "person_status": person["person_status"] or None,
                "source_url": url,
                "retrieved_at": retrieved_at,
            }
            for person in people
        ]

    async def run(
        self,
        blocks: list[tuple[int, list[tuple[str, int]]]],
        bucket: str,
        max_runtime: float,
    ) -> None:
        limits = httpx.Limits(
            max_connections=self.workers + 8,
            max_keepalive_connections=self.workers,
            keepalive_expiry=30,
        )
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.timeout),
            limits=limits,
            follow_redirects=True,
            http2=False,
        )
        self.deadline = time.time() + max_runtime
        started = time.time()
        planned = sum(len(items) for _, items in blocks)
        print(f"[{TAG}] blocks={len(blocks)} items={planned} workers={self.workers}", flush=True)

        written = 0

        async def bound(item: tuple[str, int], block_no: int) -> tuple[int, list[dict[str, Any]]]:
            return block_no, await self.one(*item)

        for block_no, items in blocks:
            if self.stop or time.time() >= self.deadline:
                break
            tasks = [asyncio.create_task(bound(item, block_no)) for item in items]
            results: dict[int, list[dict[str, Any]]] = {}
            complete = True
            try:
                for coro in asyncio.as_completed(tasks):
                    got_block, rows = await coro
                    results[got_block] = results.get(got_block, []) + rows
                    done = sum(len(v) for v in results.values())
                    if done and done % 500 == 0:
                        elapsed = time.time() - started
                        print(
                            f"[{TAG}] {done}/{planned} rows={self.stats.people} "
                            f"people={self.stats.ok} missing={self.stats.missing} "
                            f"throttle={self.stats.throttles} rate={done/elapsed:.2f}/s",
                            flush=True,
                        )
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
                # A half block must not be written: its name asserts the whole
                # span is present, and a rerun has to be free to redo it.
                print(f"[{TAG}] block {block_no} discarded (incomplete)", flush=True)
                break

            rows = [row for _, part in sorted(results.items()) for row in part]
            self.stats.items += len(items)
            _write_block(rows, block_no, bucket)
            written += 1
            elapsed = time.time() - started
            print(
                f"[{TAG}] b{block_no:06d} rows={len(rows)} items={len(items)} "
                f"people={self.stats.people} missing={self.stats.missing} "
                f"throttle={self.stats.throttles} elapsed={elapsed/60:.1f}m",
                flush=True,
            )

        await self.client.aclose()
        elapsed = time.time() - started
        print(
            f"[{TAG}] done blocks={written} items={self.stats.items} people={self.stats.people} "
            f"ok={self.stats.ok} missing={self.stats.missing} failed={self.stats.failed} "
            f"throttle={self.stats.throttles} blocked={self.stats.blocked} "
            f"mb_in={self.stats.bytes/1e6:.1f} in {elapsed/60:.1f}m"
            + (" (stopped)" if self.stop else ""),
            flush=True,
        )


def _solo(
    item_id: str,
    priority: int,
    status: str,
    http_status: int,
    url: str,
    retrieved_at: str,
    name: str = "",
) -> dict[str, Any]:
    return {
        "item_id": item_id,
        "item_name": name or None,
        "item_status": status,
        "priority": priority,
        "http_status": http_status,
        "person_id": None,
        "person_name": None,
        "appointment_date": None,
        "person_status": None,
        "source_url": url,
        "retrieved_at": retrieved_at,
    }


def _write_block(rows: list[dict[str, Any]], block_no: int, bucket: str) -> None:
    name = f"d_b{block_no:06d}.parquet"
    path = Path("/tmp") / name
    tmp = path.with_suffix(".parquet.tmp")
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    pq.write_table(table, tmp, compression="zstd", compression_level=6)
    os.replace(tmp, path)
    size = path.stat().st_size / (1024 * 1024)
    upload(path, bucket)
    path.unlink(missing_ok=True)
    print(f"[{TAG}] {name} ok ({len(rows)} rows, {size:.2f}MB)", flush=True)


# --------------------------------------------------------------------------- #
# plan
# --------------------------------------------------------------------------- #
def plan(
    total: int, start: int, end: int, shard: int, slices: int, index: int
) -> list[tuple[int, list[tuple[str, int]]]]:
    start = max(0, start // shard * shard)
    end = min(total, -(-end // shard) * shard) if end > 0 else total
    if end <= start:
        return []
    first = start // shard
    last = (end - 1) // shard
    out: list[tuple[int, list[tuple[str, int]]]] = []
    for block in range(first, last + 1):
        if block % slices != index:
            continue
        out.append((block, None))
    return out


# --------------------------------------------------------------------------- #
# repair: re-fetch items that a previous pass stored with an error status
# --------------------------------------------------------------------------- #
def error_ids(bucket: str, limit: int, per_slice: int, index: int) -> list[str]:
    result = hf("buckets", "list", bucket.rstrip("/"), "--format", "quiet")
    if result.returncode != 0:
        raise RuntimeError("list_failed")
    names = sorted(
        Path(line.strip()).name
        for line in result.stdout.splitlines()
        if re.fullmatch(r"d_b\d{6}\.parquet", Path(line.strip()).name)
    )
    names = [name for position, name in enumerate(names) if position % per_slice == index]
    found: list[str] = []
    for name in reversed(names):
        local = Path("/tmp") / f"repair_{name}"
        if hf("buckets", "cp", f"{bucket.rstrip('/')}/{name}", str(local)).returncode != 0:
            continue
        try:
            table = pq.read_table(local, columns=["item_id", "item_status"])
            found.extend(
                row["item_id"]
                for row in table.to_pylist()
                if row["item_status"] == "error" and row["item_id"]
            )
        except Exception:
            pass
        finally:
            local.unlink(missing_ok=True)
        if len(found) >= limit:
            break
    return found[:limit]


async def repair(base: str, bucket: str, args: argparse.Namespace) -> int:
    ids = error_ids(bucket, args.repair, args.total_slices, args.slice_idx)
    print(f"[{TAG}] repair candidates={len(ids)}", flush=True)
    if not ids:
        return 0
    worker = Worker(base, args.workers, args.timeout)
    worker.client = httpx.AsyncClient(
        timeout=httpx.Timeout(args.timeout),
        limits=httpx.Limits(
            max_connections=args.workers + 8, max_keepalive_connections=args.workers
        ),
        follow_redirects=True,
        http2=False,
    )
    worker.deadline = time.time() + args.max_runtime_sec
    chunks = [ids[i : i + args.shard_items] for i in range(0, len(ids), args.shard_items)]
    index = 0
    try:
        for chunk in chunks:
            if worker.stop or time.time() >= worker.deadline:
                break
            tasks = [asyncio.create_task(worker.one(item_id, -99)) for item_id in chunk]
            rows: list[dict[str, Any]] = []
            try:
                for coro in asyncio.as_completed(tasks):
                    rows.extend(await coro)
            except Stop:
                worker.stop = True
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            if worker.stop or not rows:
                continue
            name = f"d_r{index:05d}.parquet"
            path = Path("/tmp") / name
            tmp = path.with_suffix(".parquet.tmp")
            pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), tmp,
                           compression="zstd", compression_level=6)
            os.replace(tmp, path)
            upload(path, bucket)
            path.unlink(missing_ok=True)
            index += 1
            print(
                f"[{TAG}] {name} items={len(chunk)} rows={len(rows)} "
                f"recovered={sum(1 for row in rows if row['item_status'] == 'ok')}",
                flush=True,
            )
    finally:
        await worker.client.aclose()
    print(f"[{TAG}] repair done files={index} candidates={len(ids)}", flush=True)
    return 0


def main() -> int:
    global TAG

    parser = argparse.ArgumentParser()
    parser.add_argument("--slice-idx", type=int, default=0)
    parser.add_argument("--total-slices", type=int, default=1)
    parser.add_argument("--start-idx", type=int, default=0)
    parser.add_argument("--end-idx", type=int, default=0, help="0 = to the end of the queue")
    parser.add_argument("--shard-items", type=int, default=2000)
    parser.add_argument("--workers", type=int, default=32)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--max-runtime-sec", type=int, default=19_000)
    parser.add_argument("--smoke", type=int, default=0, help="parse N items, print, upload nothing")
    parser.add_argument("--repair", type=int, default=0,
                        help="re-fetch up to N items already stored as errors, then exit")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    TAG = f"d{args.slice_idx:02d}"
    base = os.environ["URL_D"].strip()
    bucket = os.environ["HF_BUCKET_D"].strip()

    if args.repair:
        return asyncio.run(repair(base, bucket, args))

    queue = load_queue(os.environ["QUEUE_D"].strip())
    total = len(queue)
    end = args.end_idx if args.end_idx > 0 else total

    if args.smoke:
        return asyncio.run(smoke(base, queue, args))

    done = list_shards(bucket)
    print(f"[{TAG}] stored blocks={len(done)}", flush=True)
    blocks = plan(total, args.start_idx, end, args.shard_items, args.total_slices, args.slice_idx)
    todo = [(no, [queue[i] for i in range(no * args.shard_items,
                                        min(total, (no + 1) * args.shard_items))])
            for no, _ in blocks if no not in done]
    print(
        f"[{TAG}] range=[{args.start_idx},{end}) blocks={len(blocks)} todo={len(todo)} "
        f"items={sum(len(b) for _, b in todo)}",
        flush=True,
    )
    if not todo:
        print(f"[{TAG}] nothing left to do", flush=True)
        return 0
    if args.dry_run:
        for no, items in todo:
            print(f"[{TAG}] dry-run block={no} items={len(items)} "
                  f"first={items[0][0]} last={items[-1][0]}", flush=True)
        return 0

    worker = Worker(base, args.workers, args.timeout)
    asyncio.run(worker.run(todo, bucket, args.max_runtime_sec))
    return 0


async def smoke(base: str, queue: list[tuple[str, int]], args: argparse.Namespace) -> int:
    """Fetch a handful of items and prove the identifiers come back unmasked."""
    worker = Worker(base, 1, args.timeout)
    worker.client = httpx.AsyncClient(timeout=httpx.Timeout(args.timeout), follow_redirects=True)
    worker.deadline = time.time() + 600
    picked = [queue[i] for i in range(args.slice_idx, len(queue), args.total_slices)][: args.smoke]
    people = 0
    unmasked = 0
    blocked = 0
    seen: set[str] = set()
    for item_id, priority in picked:
        try:
            rows = await worker.one(item_id, priority)
        except Stop:
            blocked += 1
            print(f"[{TAG}] smoke {item_id} stopped (blocked)", flush=True)
            break
        except Exception as exc:
            print(f"[{TAG}] smoke {item_id} failed {type(exc).__name__}", flush=True)
            continue
        ids = [row["person_id"] for row in rows if row["person_id"]]
        people += len(ids)
        unmasked += sum(1 for value in ids if re.fullmatch(r"\d{8}", value) and "*" not in value)
        seen.update(ids)
        sample = [(row["person_name"], row["appointment_date"], row["person_status"])
                  for row in rows[:3] if row["person_id"]]
        print(
            f"[{TAG}] smoke {item_id} status={rows[0]['item_status']} "
            f"http={rows[0]['http_status']} people={len(ids)} "
            f"item={rows[0]['item_name']!r} sample={sample}",
            flush=True,
        )
    await worker.client.aclose()
    ok = people > 0 and unmasked == people
    print(
        f"[{TAG}] SMOKE verdict ok={ok} items={len(picked)} people={people} "
        f"unmasked={unmasked} unique={len(seen)} blocked={blocked} "
        f"throttle={worker.stats.throttles}",
        flush=True,
    )
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
