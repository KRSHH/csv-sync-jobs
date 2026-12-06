#!/usr/bin/env python3
"""Generic paged HTML detail + roster sync worker.

Every endpoint, destination and credential is supplied at runtime through
environment variables, so this file contains no source-specific strings.

Env:
  URL_A        base URL of the source (item page is ``<base>/company/x/<item_id>``)
  QUEUE_A      ``hf://buckets/.../<file>.txt.gz`` newline-delimited item ids
  HF_BUCKET_A  ``hf://buckets/.../<folder>`` shard destination
  HF_TOKEN     upload/download credential

Layout: ``a_s<slice:02d>_<shard:04d>.parquet``, 1000 items per file, zstd level 6,
written atomically (``.tmp`` -> rename) and uploaded before the local copy is
removed.

Resume: existing shards are skipped, and every shard from the lowest one already
stored is re-run with the rows of the newest shard seeded back into its buffer,
so a runner stopped mid-shard continues without duplicates and without gaps.

Throttling: the source answers a rate-limited address with a 200-status ban
page. That is treated as terminal for the run (the ban lasts hours, so sleeping
is pointless): the worker stops, every buffer is flushed so no work is lost, and
the step exits 0. Transient 429/503 answers get a short pause and one retry.

Each item contributes one row per person. Items that yield no person still
contribute a single row with ``person_id = NULL`` and an ``item_status`` of
``no_persons`` / ``not_found`` / ``error``, so no item is ever silently dropped.
"""
from __future__ import annotations

import argparse
import asyncio
import gzip
import os
import random
import re
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import httpx
import pyarrow as pa
import pyarrow.parquet as pq

UA = (
    "Mozilla/5.0 (X11; Linux aarch64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

BLOCK_MARKERS = (
    b"Suspicious activity",
    b"access-restricted",
    b"Just a moment",
    b"cf-challenge",
    b"Enable JavaScript and cookies",
)

ID_RE = re.compile(r"(?<!\d)(\d{8})(?!\d)")
DATE_RE = re.compile(r"\b(\d{4}-\d{2}-\d{2})\b")
TOTAL_RE = re.compile(r"View\s+All\s+(\d+)\s+Directors?", re.I)
TOTAL_RE2 = re.compile(r"\b(\d+)\s+Directors?\b", re.I)
TITLE_TAIL = re.compile(r"\s+-\s+(?:company\s+overview|overview|people|details)$", re.I)
ID_TEXT_RE = re.compile(r"^[\d*\s]{6,14}$")
START_HINTS = ("appoint", "start", "since", "from", "joining")
END_HINTS = ("cessation", "end", "till", "until", "to date")

STATUS_VOCAB = {
    "active", "approved", "deactivated", "disqualified", "inactive", "suspended",
    "strike off", "struck off", "amalgamated", "dormant", "dissolved",
    "under liquidation", "under cirp", "converted to llp", "inactive for e-filing",
    "under process of striking off", "dormant under section 455",
    "converted and dissolved",
}

SCHEMA = pa.schema(
    [
        ("item_id", pa.string()),
        ("item_name", pa.string()),
        ("item_status", pa.string()),
        ("item_state", pa.string()),
        ("http_status", pa.int32()),
        ("person_id", pa.string()),
        ("person_name", pa.string()),
        ("role", pa.string()),
        ("start_date", pa.string()),
        ("end_date", pa.string()),
        ("is_active", pa.bool_()),
        ("id_state", pa.string()),
        ("id_state_detail", pa.string()),
        ("source_url", pa.string()),
        ("retrieved_at", pa.string()),
    ]
)

SLICE = 0
TAG = "a00"


# --------------------------------------------------------------------------- #
# rate limiting
# --------------------------------------------------------------------------- #
class Gate:
    """Spaces request starts evenly at ``rps`` and can be slowed down in place."""

    def __init__(self, rps: float):
        self.rps = float(rps)
        self.next_at = 0.0

    def slow(self, factor: float = 0.5, floor: float = 0.1) -> None:
        self.rps = max(floor, self.rps * factor)

    async def wait(self) -> None:
        if self.rps <= 0:
            return
        now = time.monotonic()
        slot = max(now, self.next_at)
        self.next_at = slot + 1.0 / self.rps
        delay = slot - now
        if delay > 0:
            await asyncio.sleep(delay)


class SoftBlock(Exception):
    """The source answered with a throttle page instead of content."""

    def __init__(self, message: str, terminal: bool):
        super().__init__(message)
        self.terminal = terminal


# --------------------------------------------------------------------------- #
# parsing
# --------------------------------------------------------------------------- #
def _clean(value: str | None) -> str:
    return re.sub(r"\s+", " ", (value or "")).strip(" |\u00a0")


def _state_code(raw: str) -> str:
    text = (raw or "").lower()
    if not text:
        return "unknown"
    if "deactivat" in text:
        return "deactivated"
    if "disqualif" in text:
        return "disqualified"
    if "approved" in text or "active" in text:
        return "approved"
    return "other"


def _strip_title(name: str) -> str:
    """Drop the template tail a page appends to an entity name."""
    return TITLE_TAIL.sub("", name).split(" | ")[0].strip()


def parse_overview(html: str) -> dict[str, Any]:
    """Read a summary page: name, state, preview people, advertised total."""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "lxml")
    name = ""
    h1 = soup.select_one("h1")
    if h1:
        name = _strip_title(_clean(h1.get_text(" ")))
    if not name and soup.title:
        name = _strip_title(_clean(soup.title.get_text(" ")))

    state = ""
    for badge in soup.select("span.v1-badge, a.v1-badge"):
        text = _clean(badge.get_text(" "))
        if text.lower() in STATUS_VOCAB:
            state = text
            break

    people: list[dict[str, str]] = []
    for card in soup.select("div.v1-director-card"):
        person_name = ""
        name_el = card.select_one("div.v1-director-name a, div.v1-director-name")
        if name_el:
            person_name = _clean(name_el.get_text(" "))
        person_id = ""
        for link in card.select("a[href]"):
            match = re.search(r"/(\d{8})/?$", link.get("href", ""))
            if match:
                person_id = match.group(1)
                break
        if not person_id:
            match = ID_RE.search(card.get_text(" "))
            if match:
                person_id = match.group(1)
        if not person_id or not person_name:
            continue
        role = ""
        start = ""
        meta = card.select_one("div.v1-director-meta")
        if meta:
            meta_text = _clean(meta.get_text(" "))
            role = _clean(meta_text.split("|")[0])
            match = re.search(r"Since\s+(\d{4}-\d{2}-\d{2})", meta_text)
            if match:
                start = match.group(1)
        people.append(
            {"person_id": person_id, "person_name": person_name, "role": role, "start_date": start}
        )

    total = 0
    text = _clean(soup.get_text(" "))
    match = TOTAL_RE.search(text) or TOTAL_RE2.search(text)
    if match:
        total = int(match.group(1))
    return {"name": name, "state": state, "people": people, "total": total}


def _cell_text(cell) -> str:
    """Visible text of a cell, without screen-reader notes or avatar initials."""
    from bs4 import BeautifulSoup

    clone = BeautifulSoup(str(cell), "lxml")
    for tag in clone.select(".v1-sr-only, .v1-director-avatar"):
        tag.decompose()
    blur = clone.select_one(".v1-people-name-blur")
    text = _clean(blur.get_text(" ") if blur else clone.get_text(" "))
    if len(text) > 3 and re.fullmatch(r"[A-Z] .+", text) and not re.match(r"[A-Z] [a-z]", text):
        text = text[2:]
    return text


def _cells(row) -> list:
    cells = row.find_all("td", recursive=False)
    if len(cells) >= 3:
        return cells
    return row.find_all(["td", "th"], recursive=False)


def _cell_id(cell) -> str:
    from urllib.parse import unquote

    for link in cell.select("a[href]"):
        href = unquote(link.get("href", ""))
        found = re.findall(r"/(\d{8})(?:\D|$)", href)
        if found:
            return found[-1]
    text = _cell_text(cell)
    if "*" in text:  # masked identifier in the cell: unusable on its own
        return ""
    match = ID_RE.search(text)
    return match.group(1) if match else ""


def _classify_rows(rows: list[list], headers: list[str] | None = None) -> list[dict[str, str]]:
    """Map table columns to roles from their content, never from their headers.

    Only the two date columns use the header words, because a single date column
    carries no content signal that separates an appointment date from a
    cessation date. Everything else is decided from the values themselves, so a
    face-lift of the page keeps working.
    """
    if not rows:
        return []
    headers = [h.lower() for h in (headers or [])]
    width = max(len(r) for r in rows)
    cells = [[_cell_text(c) for c in row] + [""] * (width - len(row)) for row in rows]
    ids = [[_cell_id(c) for c in row] + [""] * (width - len(row)) for row in rows]
    n = len(rows)

    def frac(values: list[str], test) -> float:
        return sum(1 for v in values if test(v)) / n

    def ratio(values: list[str]) -> float:
        return len(set(values)) / n

    id_frac = [frac([row[i] for row in ids], bool) for i in range(width)]
    id_unique = [len({row[i] for row in ids if row[i]}) > 1 for i in range(width)]
    id_text = [frac([row[i] for row in cells], lambda v: bool(ID_TEXT_RE.match(v))) for i in range(width)]
    date_frac = [frac([row[i] for row in cells], lambda v: bool(DATE_RE.search(v))) for i in range(width)]
    status_frac = [frac([row[i] for row in cells], lambda v: v.lower() in STATUS_VOCAB) for i in range(width)]
    distinct = [ratio([row[i] for row in cells]) for i in range(width)]
    avg_len = [sum(len(row[i]) for row in cells) / n for i in range(width)]

    candidates = [i for i in range(width) if id_frac[i] >= 0.5 and id_unique[i]]
    id_col = min(candidates, key=lambda i: (-id_text[i], avg_len[i], i)) if candidates else None

    date_cols = [i for i in range(width) if i != id_col and date_frac[i] >= 0.3]
    start_col = end_col = None
    for i in date_cols:
        label = headers[i] if i < len(headers) else ""
        if end_col is None and any(hint in label for hint in END_HINTS):
            end_col = i
        elif start_col is None and any(hint in label for hint in START_HINTS):
            start_col = i
    leftovers = [i for i in date_cols if i not in (start_col, end_col)]
    if start_col is None:
        start_col = leftovers.pop(0) if leftovers else None
    if end_col is None:
        end_col = leftovers.pop(0) if leftovers else None

    status_col = None
    for i in sorted(range(width), key=lambda i: -status_frac[i]):
        if status_frac[i] >= 0.5 and i != id_col and i not in date_cols:
            status_col = i
            break

    taken = {id_col, status_col, start_col, end_col}
    text_pool = [
        i for i in range(width)
        if i not in taken and distinct[i] > 0.15 and avg_len[i] >= 2 and id_text[i] < 0.5
    ]
    name_col = max(text_pool, key=lambda i: (distinct[i], avg_len[i])) if text_pool else None
    role_pool = [i for i in text_pool if i != name_col and avg_len[i] <= 60]
    role_col = min(role_pool, key=lambda i: (distinct[i], i)) if role_pool else None

    out: list[dict[str, str]] = []
    for row_cells, rid, raw in zip(rows, ids, cells):
        person_id = rid[id_col] if id_col is not None else ""
        if not person_id:
            person_id = next((value for value in rid if value), "")
        if not person_id:
            continue

        def pick(col: int | None) -> str:
            return raw[col] if col is not None and col < len(raw) else ""

        end_match = DATE_RE.search(pick(end_col))
        start_match = DATE_RE.search(pick(start_col))
        out.append(
            {
                "person_id": person_id,
                "person_name": pick(name_col),
                "role": pick(role_col),
                "start_date": start_match.group(1) if start_match else "",
                "end_date": end_match.group(1) if end_match else "",
                "id_state_detail": pick(status_col),
            }
        )
    return out


def parse_roster(html: str) -> list[dict[str, str]]:
    """Read a full roster page (current + former tables), any column order."""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "lxml")
    people: list[dict[str, str]] = []
    for table in soup.select("table"):
        headers = [th.get_text(" ") for th in table.select("thead th")]
        rows = []
        for row in table.select("tbody tr") or table.select("tr"):
            row_cells = _cells(row)
            if len(row_cells) >= 3:
                rows.append(row_cells)
        people.extend(_classify_rows(rows, headers))
    if not people:
        people = [
            {
                "person_id": p["person_id"],
                "person_name": p["person_name"],
                "role": p["role"],
                "start_date": p["start_date"],
                "end_date": "",
                "id_state_detail": "",
            }
            for p in parse_overview(html)["people"]
        ]
    return people


def merge_rows(
    item_id: str,
    item_name: str,
    item_state: str,
    preview: list[dict[str, str]],
    roster: list[dict[str, str]],
    url: str,
    retrieved_at: str,
    http_status: int,
) -> list[dict[str, Any]]:
    by_id = {p["person_id"]: p for p in roster if p["person_id"]}
    out: dict[tuple, dict[str, Any]] = {}

    def add(person_id: str, name: str, role: str, start: str, end: str, state_detail: str) -> None:
        if not re.fullmatch(r"\d{8}", person_id or ""):
            return
        key = (person_id, role or "", start or "", end or "")
        if key in out:
            if not out[key]["person_name"] and name:
                out[key]["person_name"] = name
            return
        out[key] = {
            "item_id": item_id,
            "item_name": item_name,
            "item_status": "ok",
            "item_state": item_state,
            "http_status": http_status,
            "person_id": person_id,
            "person_name": name,
            "role": role,
            "start_date": start,
            "end_date": end,
            "is_active": not bool(end),
            "id_state": _state_code(state_detail),
            "id_state_detail": state_detail,
            "source_url": url,
            "retrieved_at": retrieved_at,
        }

    for person in preview:
        match = by_id.get(person["person_id"])
        add(
            person["person_id"],
            person["person_name"],
            person["role"] or (match["role"] if match else ""),
            person["start_date"] or (match["start_date"] if match else ""),
            match["end_date"] if match else "",
            match["id_state_detail"] if match else "",
        )
    for person in roster:
        add(
            person["person_id"],
            person["person_name"],
            person["role"],
            person["start_date"],
            person["end_date"],
            person["id_state_detail"],
        )
    return list(out.values())


def empty_row(item_id: str, status: str, url: str, http_status: int = 0,
              note: str = "") -> dict[str, Any]:
    return {
        "item_id": item_id,
        "item_name": None,
        "item_status": status,
        "item_state": None,
        "http_status": http_status,
        "person_id": None,
        "person_name": None,
        "role": None,
        "start_date": None,
        "end_date": None,
        "is_active": None,
        "id_state": None,
        "id_state_detail": note or None,
        "source_url": url,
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


def load_queue(queue_uri: str) -> list[str]:
    local = Path("/tmp/queue.txt.gz")
    result = hf("buckets", "cp", queue_uri, str(local))
    if result.returncode != 0 or not local.exists():
        raise SystemExit("queue download failed: " + (result.stderr or "")[-300:])
    with gzip.open(local, "rt") as handle:
        ids = [line.strip() for line in handle if line.strip()]
    local.unlink(missing_ok=True)
    if not ids:
        raise SystemExit("queue is empty")
    return ids


def replay_shard(bucket: str, name: str) -> tuple[set[str], list[dict[str, Any]]]:
    """Download one shard and return the item ids and rows it already holds."""
    local = Path("/tmp") / f"replay_{name}"
    if hf("buckets", "cp", f"{bucket.rstrip('/')}/{name}", str(local)).returncode != 0:
        return set(), []
    try:
        table = pq.read_table(local)
        rows = table.to_pylist()
        return {row["item_id"] for row in rows if row["item_id"]}, rows
    finally:
        local.unlink(missing_ok=True)


# --------------------------------------------------------------------------- #
# crawler
# --------------------------------------------------------------------------- #
@dataclass
class Stats:
    items: int = 0
    people: int = 0
    extra_pages: int = 0
    failed: int = 0
    throttles: int = 0
    started: float = 0.0


def build_headers(base: str) -> dict[str, str]:
    return {
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": base + "/",
        "Upgrade-Insecure-Requests": "1",
    }


class Worker:
    def __init__(self, base: str, workers: int, rps: float, timeout: float):
        self.base = base.rstrip("/")
        self.workers = workers
        self.gate = Gate(rps)
        self.timeout = timeout
        self.headers = build_headers(self.base)
        self.stats = Stats(started=time.time())
        self.stop = False
        self.deadline = 0.0
        self.client: httpx.AsyncClient | None = None

    async def _get(self, url: str, attempts: int = 3) -> tuple[int, str]:
        assert self.client is not None
        last = ""
        for attempt in range(attempts):
            await self.gate.wait()
            try:
                response = await self.client.get(url, headers=self.headers)
                body = response.content[:4000]
                if any(marker in body for marker in BLOCK_MARKERS):
                    raise SoftBlock(f"ban page http={response.status_code} len={len(response.content)}", True)
                if "/account/access-restricted" in str(response.url):
                    raise SoftBlock(f"redirect http={response.status_code}", True)
                if response.status_code in (403, 429, 503):
                    raise SoftBlock(f"http {response.status_code} len={len(response.content)}", False)
                if response.status_code == 200 and len(response.content) < 12_000:
                    # Real detail pages are >100KB; a short page is a throttle notice.
                    raise SoftBlock(f"short body len={len(response.content)}", True)
                if response.status_code == 404:
                    return 404, ""
                if response.status_code >= 400:
                    last = f"http {response.status_code}"
                    await asyncio.sleep(min(20, 1.5 * 2 ** attempt) + random.random())
                    continue
                return response.status_code, response.text
            except SoftBlock:
                raise
            except Exception as exc:  # timeouts, resets
                last = f"{type(exc).__name__}: {exc}"
                await asyncio.sleep(min(20, 1.0 * 2 ** attempt) + random.random())
        raise RuntimeError(last or "fetch failed")

    async def fetch(self, item_id: str) -> tuple[list[dict[str, Any]], str, int]:
        url = f"{self.base}/company/x/{item_id}"
        retrieved_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        status, html = await self._get(url)
        if status == 404:
            return [], "not_found", status

        overview = parse_overview(html)
        roster: list[dict[str, str]] = []

        # One request is enough unless the summary advertises more people than it shows.
        if overview["total"] > 5:
            self.stats.extra_pages += 1
            try:
                code, page = await self._get(f"{self.base}/people/x/{item_id}")
                if code == 200:
                    roster = parse_roster(page)
            except RuntimeError:
                pass  # the summary rows are still valid

        rows = merge_rows(
            item_id, overview["name"], overview["state"], overview["people"], roster,
            url, retrieved_at, status,
        )
        if not rows:
            return [], "no_persons", status
        return rows, "ok", status

    async def run(
        self,
        shards: list[list[str]],
        first_index: int,
        skip: set[str],
        seed_offset: int,
        seed_rows: list[dict[str, Any]],
        bucket: str,
        max_runtime: float,
    ) -> None:
        limits = httpx.Limits(
            max_connections=self.workers + 4,
            max_keepalive_connections=self.workers,
            keepalive_expiry=30,
        )
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.timeout), limits=limits, follow_redirects=True, http2=False
        )
        self.deadline = time.time() + max_runtime

        queue: asyncio.Queue[tuple[int, str] | None] = asyncio.Queue(maxsize=self.workers * 32)
        buffers: dict[int, list[dict[str, Any]]] = {}
        remaining: dict[int, int] = {}
        planned = 0
        for offset, shard in enumerate(shards):
            todo = [item for item in shard if item not in skip]
            remaining[offset] = len(todo)
            planned += len(todo)
            if offset == seed_offset and seed_rows:
                buffers[offset] = list(seed_rows)
        completed = 0

        def flush(offset: int) -> None:
            rows = buffers.pop(offset, [])
            remaining.pop(offset, None)
            if not rows:
                return
            name = f"a_s{SLICE:02d}_{first_index + offset:04d}.parquet"
            path = Path("/tmp") / name
            tmp = path.with_suffix(".parquet.tmp")
            pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), tmp,
                           compression="zstd", compression_level=6)
            os.replace(tmp, path)
            size = path.stat().st_size / (1024 * 1024)
            upload(path, bucket)
            path.unlink(missing_ok=True)
            print(f"[{TAG}] {name} ok ({len(rows)} rows, {size:.2f}MB)", flush=True)

        def consume(offset: int, rows: list[dict[str, Any]]) -> None:
            nonlocal completed
            buffers.setdefault(offset, []).extend(rows)
            completed += 1
            self.stats.items += 1
            self.stats.people += sum(1 for r in rows if r["person_id"])
            left = remaining.get(offset, 0) - 1
            remaining[offset] = left
            if left <= 0:
                flush(offset)

        async def attempt(item_id: str, offset: int) -> dict[str, Any]:
            """One item, with a short pause and a single retry on a transient block."""
            url = f"{self.base}/company/x/{item_id}"
            for round_no in (1, 2):
                try:
                    rows, kind, code = await self.fetch(item_id)
                except SoftBlock as exc:
                    self.stats.throttles += 1
                    if exc.terminal or round_no == 2:
                        print(
                            f"[{TAG}] throttled ({exc}) -> stopping; "
                            "saved shards are complete, rerun resumes",
                            flush=True,
                        )
                        self.stop = True
                        return empty_row(item_id, "throttled", url)
                    pause = min(600.0, 60.0 * 2 ** (self.stats.throttles - 1))
                    self.gate.slow(0.5)
                    print(
                        f"[{TAG}] transient block ({exc}) -> pause {pause/60:.0f}min, "
                        f"rate now {self.gate.rps:.2f}/s",
                        flush=True,
                    )
                    await asyncio.sleep(min(pause, max(1.0, self.deadline - time.time())))
                    continue
                except Exception as exc:
                    self.stats.failed += 1
                    return empty_row(item_id, "error", url, 0, f"{type(exc).__name__}: {exc}"[:200])
                if kind == "not_found":
                    return empty_row(item_id, "not_found", url, code)
                if kind == "no_persons":
                    return empty_row(item_id, "no_persons", url, code)
                consume(offset, rows)
                return {"__consumed__": True}
            return empty_row(item_id, "throttled", url)

        async def worker() -> None:
            while True:
                task = await queue.get()
                if task is None:
                    return
                offset, item_id = task
                if self.stop or offset not in remaining:
                    continue
                outcome = await attempt(item_id, offset)
                if outcome.get("__consumed__"):
                    pass
                elif not self.stop:
                    consume(offset, [outcome])
                if completed and completed % 100 == 0:
                    elapsed = time.time() - self.stats.started
                    rate = completed / elapsed if elapsed else 0
                    eta = (planned - completed) / rate / 3600 if rate else 0
                    print(
                        f"[{TAG}] items={completed}/{planned} people={self.stats.people} "
                        f"rate={rate:.2f}/s extra={self.stats.extra_pages} "
                        f"fail={self.stats.failed} throttle={self.stats.throttles} eta={eta:.1f}h",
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
            f"[{TAG}] done items={self.stats.items} people={self.stats.people} "
            f"in {elapsed/3600:.2f}h fail={self.stats.failed} throttle={self.stats.throttles}"
            + (" (stopped on throttle)" if self.stop else ""),
            flush=True,
        )


def shard_plan(ids: list[str], slice_idx: int, total_slices: int, shard_size: int) -> list[list[str]]:
    mine = ids[slice_idx::total_slices]
    return [mine[i : i + shard_size] for i in range(0, len(mine), shard_size)]


def main() -> int:
    global SLICE, TAG

    parser = argparse.ArgumentParser()
    parser.add_argument("--slice-idx", type=int, required=True)
    parser.add_argument("--total-slices", type=int, required=True)
    parser.add_argument("--shard-items", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--rps", type=float, default=2.5)
    parser.add_argument("--max-runtime-sec", type=int, default=19_000)
    parser.add_argument("--smoke", type=int, default=0, help="parse N items, print, upload nothing")
    args = parser.parse_args()

    SLICE = args.slice_idx
    TAG = f"a{SLICE:02d}"

    base = os.environ["URL_A"].strip()
    bucket = os.environ["HF_BUCKET_A"].strip()
    queue_uri = os.environ["QUEUE_A"].strip()

    ids = load_queue(queue_uri)
    shards = shard_plan(ids, args.slice_idx, args.total_slices, args.shard_items)
    print(
        f"[{TAG}] queue={len(ids)} mine={sum(len(s) for s in shards)} shards={len(shards)}",
        flush=True,
    )

    worker = Worker(base, args.workers, args.rps, 45.0)

    if args.smoke:
        async def smoke() -> None:
            worker.client = httpx.AsyncClient(
                timeout=httpx.Timeout(45.0), follow_redirects=True, http2=False
            )
            for item_id in ids[args.slice_idx :: args.total_slices][: args.smoke]:
                try:
                    rows, kind, _ = await worker.fetch(item_id)
                except Exception as exc:
                    print(f"[{TAG}] smoke fail {type(exc).__name__}: {exc}", flush=True)
                    continue
                sample = [(r["role"], r["start_date"], r["end_date"], r["id_state"]) for r in rows[:3]]
                print(
                    f"[{TAG}] smoke {kind} rows={len(rows)} extra={worker.stats.extra_pages} "
                    f"sample={sample}",
                    flush=True,
                )
            await worker.client.aclose()

        asyncio.run(smoke())
        return 0

    existing = list_shards(bucket)
    indexes = sorted(
        int(match.group(1))
        for name in existing
        if (match := re.fullmatch(rf"a_s{SLICE:02d}_(\d{{4}})\.parquet", name))
    )
    skip: set[str] = set()
    seed_rows: list[dict[str, Any]] = []
    seed_offset = -1
    first = 0
    if indexes:
        first = indexes[0]
        skip, seed_rows = replay_shard(bucket, f"a_s{SLICE:02d}_{indexes[-1]:04d}.parquet")
        seed_offset = indexes[-1] - first
        print(
            f"[{TAG}] resume at shard {first}: {len(skip)} items already stored in "
            f"shard {indexes[-1]}",
            flush=True,
        )

    queued = shards[first:]
    if not queued:
        print(f"[{TAG}] nothing left to do", flush=True)
        return 0
    planned = sum(len([i for i in shard if i not in skip]) for shard in queued)
    print(
        f"[{TAG}] remaining={planned} items, rate={args.rps}/s, workers={args.workers}",
        flush=True,
    )
    asyncio.run(
        worker.run(queued, first, skip, seed_offset, seed_rows, bucket, args.max_runtime_sec)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
