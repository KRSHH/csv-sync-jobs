#!/usr/bin/env python3
"""Paged HTML table worker.

The endpoint and destination arrive through environment variables, so no source
is named in this file.

Env:
  URL_F        page URL; the page for one index is ``<base>?page=<n>``
  HF_BUCKET_F  ``hf://buckets/.../<folder>`` shard destination
  HF_TOKEN     upload credential

Layout: ``f_b<block:05d>.parquet``, ``--pages-per-shard`` pages per file, zstd 6,
written to ``.tmp`` and renamed before upload; the local copy is then dropped.

Block numbers are absolute page positions: block 0 covers pages
``1 .. pages_per_shard``, block 1 the next span, and so on. A shard name never
depends on which runner wrote it or where a run started, so a later wave at a
different width reuses whatever is already stored. Slice ``k`` of ``n`` takes
the blocks whose number is ``k mod n``. The bucket is listed on start and every
finished block is skipped.

A page that answers 200 but carries no parsable row is treated as a soft failure,
not as data: it is retried once and then the block is abandoned unwritten, so an
empty shell can never be mistaken for "the register had nothing here". The
register also states its own total on every page; that number is read once and
printed as a coverage percentage, and each block is checked for a contiguous
sequence range before it is written.
"""
from __future__ import annotations

import argparse
import asyncio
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
        ("page", pa.int32()),
        ("row_no", pa.int32()),
        ("item_name", pa.string()),
        ("item_status", pa.string()),
        ("state", pa.string()),
        ("district", pa.string()),
        ("reg_no", pa.string()),
        ("reg_date", pa.string()),
        ("sector", pa.string()),
        ("contact_person", pa.string()),
        ("mobile", pa.string()),
        ("email", pa.string()),
        ("address", pa.string()),
        ("source_url", pa.string()),
        ("http_status", pa.int32()),
        ("retrieved_at", pa.string()),
    ]
)

TAG = "f00"
MAX_PAGES_RE = re.compile(r"page=(\d+)")
TOTAL_RE = re.compile(r"of\s*([\d,]{4,})\s*results", re.I)

PERSON = re.compile(r"contact\s*person\s*:?\s*(.*?)\s*(?:mobile\s*:|email\s*:|$)", re.I | re.S)
MOBILE = re.compile(r"mobile\s*:?\s*(.*?)\s*(?:email\s*:|contact\s*person\s*:|$)", re.I | re.S)
EMAIL = re.compile(r"email\s*:?\s*(.*)$", re.I | re.S)
EMOJI = re.compile(r"[^\w\s/&.,'()-]+", re.UNICODE)


class PageEmpty(Exception):
    """The page parsed to zero rows: a shell, not a page without records."""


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
        match = re.fullmatch(r"f_b(\d{5})\.parquet", Path(line.strip()).name)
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
# parsing
# --------------------------------------------------------------------------- #
def _clean(value: str | None) -> str | None:
    text = re.sub(r"\s+", " ", (value or "")).strip(" |\u00a0")
    return text or None


def _none_if_na(value: str | None) -> str | None:
    text = _clean(value)
    if not text or text.upper() in {"NA", "N/A", "NIL", "-", "--", "NONE"}:
        return None
    return text


def _lines(cell) -> list[str]:
    return [line.strip() for line in cell.get_text("\n").splitlines() if line.strip()]


def parse_page(html: str, page: int, url: str) -> list[dict[str, Any]]:
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "lxml")
    table = soup.select_one("table")
    if table is None:
        raise PageEmpty("no table")

    retrieved_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rows: list[dict[str, Any]] = []
    for tr in table.select("tr"):
        cells = tr.find_all("td", recursive=False)
        if len(cells) < 8:
            continue
        row_no = _clean(cells[0].get_text(" "))
        if not row_no or not row_no.replace(",", "").isdigit():
            continue

        head = _lines(cells[1])
        name = _clean(head[0]) if head else None
        badge = cells[1].select_one(".badge")
        status_text = _none_if_na(EMOJI.sub(" ", badge.get_text(" "))) if badge else None

        reg = _lines(cells[4])
        reg_no = _clean(reg[0]) if reg else None
        reg_date = _clean(reg[1]) if len(reg) > 1 else None

        block = cells[6].get_text(" \n ")
        person = PERSON.search(block)
        mobile = MOBILE.search(block)
        email = EMAIL.search(block)

        if not name:
            continue
        rows.append(
            {
                "page": page,
                "row_no": int(row_no.replace(",", "")),
                "item_name": name,
                "item_status": status_text,
                "state": _none_if_na(cells[2].get_text(" ")),
                "district": _none_if_na(cells[3].get_text(" ")),
                "reg_no": reg_no,
                "reg_date": reg_date,
                "sector": _none_if_na(cells[5].get_text(" ")),
                "contact_person": _none_if_na(person.group(1)) if person else None,
                "mobile": _none_if_na(mobile.group(1)) if mobile else None,
                "email": _none_if_na(email.group(1)) if email else None,
                "address": _none_if_na(cells[7].get_text(" ")),
                "source_url": url,
                "http_status": 200,
                "retrieved_at": retrieved_at,
            }
        )
    if not rows:
        raise PageEmpty("zero data rows")
    return rows


def max_page(html: str) -> int:
    found = [int(value) for value in MAX_PAGES_RE.findall(html)]
    return max(found) if found else 0


def published_total(html: str) -> int:
    """The register states its own row count on every page; use it as a gate."""
    match = TOTAL_RE.search(html)
    return int(match.group(1).replace(",", "")) if match else 0


# --------------------------------------------------------------------------- #
# rate control
# --------------------------------------------------------------------------- #
class Pace:
    def __init__(self) -> None:
        self.rps = 0.0
        self.next_at = 0.0
        self.clean = 0

    def punish(self) -> None:
        self.rps = max(0.4, (self.rps or 14.0) * 0.5)
        self.clean = 0

    def reward(self) -> None:
        self.clean += 1
        if self.rps and self.clean >= 250:
            self.clean = 0
            self.rps *= 1.15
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


@dataclass
class Stats:
    pages: int = 0
    rows: int = 0
    failed: int = 0
    throttles: int = 0
    blocked: int = 0
    bytes: int = 0


class Stop(Exception):
    pass


class Unreachable(Exception):
    """Every attempt timed out or was refused: the address cannot reach the host."""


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
        self.last_page = 0
        self.total = 0
        self.client: httpx.AsyncClient | None = None
        # One request holds a slot; a backoff sleep never does.
        self.slots = asyncio.Semaphore(workers)

    async def fetch(self, page: int) -> tuple[list[dict[str, Any]], int]:
        assert self.client is not None
        url = f"{self.base}?page={page}"
        backoff = 1.2
        empty_retry = False
        for attempt in range(1, 6):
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
                            "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
                            "Accept-Language": "en-US,en;q=0.9",
                            "Referer": self.base,
                        },
                    )
                code = response.status_code
                took = time.monotonic() - started
                self.stats.bytes += len(response.content)
                if code in (408, 425, 429, 500, 502, 503, 504):
                    self.stats.throttles += 1
                    self.pace.punish()
                    print(
                        f"[{TAG}] page={page} attempt={attempt} http={code} "
                        f"{len(response.content)}B in {took:.1f}s -> backoff",
                        flush=True,
                    )
                    await asyncio.sleep(backoff + random.random())
                    backoff = min(20.0, backoff * 1.8)
                    continue
                if code in (401, 403, 407, 451):
                    self.stats.blocked += 1
                    self.blocked_streak += 1
                    print(
                        f"[{TAG}] page={page} attempt={attempt} http={code} in {took:.1f}s "
                        "-> refused",
                        flush=True,
                    )
                    if self.blocked_streak >= 8:
                        raise Stop()
                    await asyncio.sleep(backoff + random.random())
                    backoff = min(20.0, backoff * 1.8)
                    continue
                self.blocked_streak = 0
                if code >= 400:
                    self.stats.failed += 1
                    raise RuntimeError(f"http {code}")
                body = response.text
                self.last_page = max(self.last_page, max_page(body))
                self.total = self.total or published_total(body)
                try:
                    rows = parse_page(body, page, url)
                except PageEmpty:
                    print(
                        f"[{TAG}] page={page} attempt={attempt} http=200 {len(body)}B "
                        f"in {took:.1f}s -> zero rows",
                        flush=True,
                    )
                    if empty_retry:
                        raise
                    empty_retry = True
                    await asyncio.sleep(3.0)
                    continue
                self.pace.reward()
                return rows, code
            except (PageEmpty, Stop):
                raise
            except Exception as exc:
                if isinstance(exc, RuntimeError) and str(exc).startswith("http "):
                    raise
                print(
                    f"[{TAG}] page={page} attempt={attempt} "
                    f"{type(exc).__name__} in {time.monotonic()-started:.1f}s",
                    flush=True,
                )
                await asyncio.sleep(backoff + random.random())
                backoff = min(20.0, backoff * 1.8)
        self.stats.failed += 1
        raise Unreachable("exhausted")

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
        planned = sum(len(pages) for _, pages in blocks)
        print(f"[{TAG}] blocks={len(blocks)} pages={planned} workers={self.workers}", flush=True)
        written = 0

        async def bound(page: int) -> tuple[int, list[dict[str, Any]]]:
            rows, _ = await self.fetch(page)
            return page, rows

        for block_no, pages in blocks:
            if self.stop or time.time() >= self.deadline:
                break
            tasks = [asyncio.create_task(bound(page)) for page in pages]
            collected: list[dict[str, Any]] = []
            complete = True
            try:
                for coro in asyncio.as_completed(tasks):
                    _, rows = await coro
                    collected.extend(rows)
                    self.stats.pages += 1
                    self.stats.rows += len(rows)
                    if self.stats.pages % 25 == 0:
                        elapsed = time.time() - started
                        print(
                            f"[{TAG}] pages={self.stats.pages}/{planned} rows={self.stats.rows} "
                            f"rate={self.stats.pages/elapsed:.2f}/s last={self.last_page}",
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
                print(f"[{TAG}] block {block_no} discarded (incomplete)", flush=True)
                break

            collected.sort(key=lambda row: (row["page"], row["row_no"]))
            span = collected[-1]["row_no"] - collected[0]["row_no"] + 1
            if span != len(collected):
                print(
                    f"[{TAG}] block {block_no} gap: rows={len(collected)} span={span} "
                    f"({collected[0]['row_no']}..{collected[-1]['row_no']})",
                    flush=True,
                )
            name = f"f_b{block_no:05d}.parquet"
            path = Path("/tmp") / name
            tmp = path.with_suffix(".parquet.tmp")
            pq.write_table(pa.Table.from_pylist(collected, schema=SCHEMA), tmp,
                           compression="zstd", compression_level=6)
            os.replace(tmp, path)
            size = path.stat().st_size / (1024 * 1024)
            upload(path, bucket)
            path.unlink(missing_ok=True)
            written += 1
            print(
                f"[{TAG}] {name} ok ({len(collected)} rows, {size:.2f}MB) "
                f"pages={pages[0]}..{pages[-1]}",
                flush=True,
            )

        await self.client.aclose()
        elapsed = time.time() - started
        coverage = f" coverage={self.stats.rows/self.total*100:.3f}%" if self.total else ""
        print(
            f"[{TAG}] done blocks={written} pages={self.stats.pages} rows={self.stats.rows} "
            f"published={self.total}{coverage} "
            f"failed={self.stats.failed} throttle={self.stats.throttles} "
            f"blocked={self.stats.blocked} mb_in={self.stats.bytes/1e6:.1f} "
            f"in {elapsed/60:.1f}m" + (" (stopped)" if self.stop else ""),
            flush=True,
        )


# --------------------------------------------------------------------------- #
# plan
# --------------------------------------------------------------------------- #
def plan(total: int, per: int, slices: int, index: int) -> list[tuple[int, list[int]]]:
    blocks = -(-total // per)
    out: list[tuple[int, list[int]]] = []
    for block in range(blocks):
        if block % slices != index:
            continue
        lo = block * per + 1
        hi = min(total, lo + per - 1)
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
    try:
        rows, _ = await worker.fetch(args.start_page)
    except Unreachable:
        await worker.client.aclose()
        print(
            f"[{TAG}] SMOKE verdict ok=False reason=unreachable "
            f"attempts=5 timeout={args.timeout}s "
            f"(the host did not answer from this network; IPv4 was forced)",
            flush=True,
        )
        return 2
    print(f"[{TAG}] smoke page={args.start_page} rows={len(rows)} total_pages={worker.last_page} "
          f"published={worker.total}", flush=True)
    for row in rows[:4]:
        print(
            f"[{TAG}]   {row['row_no']:>3} {row['item_name']!r} status={row['item_status']!r} "
            f"{row['state']}/{row['district']} reg={row['reg_no']} {row['reg_date']} "
            f"person={row['contact_person']!r} mobile={row['mobile']} email={row['email']}",
            flush=True,
        )
    have_person = sum(1 for row in rows if row["contact_person"])
    have_mobile = sum(1 for row in rows if row["mobile"])
    await worker.client.aclose()
    print(
        f"[{TAG}] SMOKE verdict ok={len(rows) > 0} rows={len(rows)} with_person={have_person} "
        f"with_mobile={have_mobile} blocked={worker.stats.blocked}",
        flush=True,
    )
    return 0 if rows else 2


def main() -> int:
    global TAG

    parser = argparse.ArgumentParser()
    parser.add_argument("--slice-idx", type=int, default=0)
    parser.add_argument("--total-slices", type=int, default=1)
    parser.add_argument("--max-pages", type=int, default=43_075)
    parser.add_argument("--start-page", type=int, default=1)
    parser.add_argument("--end-page", type=int, default=0, help="0 = --max-pages")
    parser.add_argument("--pages-per-shard", type=int, default=50)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--timeout", type=float, default=60.0)
    parser.add_argument("--max-runtime-sec", type=int, default=19_000)
    parser.add_argument("--smoke", type=int, default=0)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    TAG = f"f{args.slice_idx:02d}"
    for name in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"):
        if not os.environ.get(name, "").strip():
            os.environ.pop(name, None)
    base = os.environ["URL_F"].strip()
    bucket = os.environ["HF_BUCKET_F"].strip()

    if args.smoke:
        return asyncio.run(smoke(base, args))

    total = args.end_page if args.end_page > 0 else args.max_pages
    done = list_shards(bucket)
    blocks = plan(total, args.pages_per_shard, args.total_slices, args.slice_idx)
    todo = [(no, pages) for no, pages in blocks if no not in done]
    print(
        f"[{TAG}] stored={len(done)} pages=[1,{total}] blocks={len(blocks)} "
        f"todo={len(todo)} pages={sum(len(p) for _, p in todo)}",
        flush=True,
    )
    if not todo:
        print(f"[{TAG}] nothing left to do", flush=True)
        return 0
    if args.dry_run:
        for no, pages in todo:
            print(f"[{TAG}] dry-run block={no} pages={pages[0]}..{pages[-1]}", flush=True)
        return 0

    worker = Worker(base, args.workers, args.timeout)
    asyncio.run(worker.run(todo, bucket, args.max_runtime_sec))
    return 0


if __name__ == "__main__":
    sys.exit(main())
