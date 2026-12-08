#!/usr/bin/env python3
"""Per-panel order-listing and PDF worker.

One panel (seat) per runner: fetch the dated order listing once, read every
row, then fetch each row's PDF with the same cookie jar and verify the magic
bytes.  No host, path, panel code or field name is spelled in this file; all
of them arrive as environment variables.

Env:
  URL_H        base URL of the site (trailing slash optional)
  PATH_H_LIST  listing path template, placeholders ``{panel}`` ``{from}``
               ``{to}``; the date values are URL-encoded by the worker
  PATH_H_PDF   PDF path template, placeholder ``{token}``
  PANELS_H     JSON array of panel codes, one per runner
  DATES_H      JSON object ``{"from": "dd/mm/yyyy", "to": "dd/mm/yyyy"}``
  HF_BUCKET_H  ``hf://buckets/.../<folder>`` shard destination
  HF_TOKEN     upload credential

Layout: ``h_p<panel:02d>_<chunk:04d>.parquet``, ``--shard-items`` rows per
file, zstd 6, written atomically and uploaded before the local copy is
dropped.  Chunk numbers are absolute row positions in the listing, so a
rerun skips what is already stored and never writes a duplicate.

A PDF that does not start with the expected magic bytes is stored with its
``pdf_status`` / ``pdf_magic`` columns rather than silently counted as good.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import html as htmllib
import json
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
import pyarrow as pa
import pyarrow.parquet as pq

UA = (
    "Mozilla/5.0 (X11; Linux aarch64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

SCHEMA = pa.schema(
    [
        ("panel_code", pa.string()),
        ("chunk", pa.int32()),
        ("row_no", pa.int32()),
        ("case_no", pa.string()),
        ("party", pa.string()),
        ("order_date", pa.string()),
        ("pdf_token", pa.string()),
        ("pdf_path", pa.string()),
        ("pdf_status", pa.int32()),
        ("pdf_magic", pa.string()),
        ("pdf_bytes", pa.int64()),
        ("retrieved_at", pa.string()),
    ]
)

TAG = "h00"

ROW = re.compile(r"<tr[^>]*>(.*?)</tr>", re.S | re.I)
CELL = re.compile(r"<td[^>]*>(.*?)</td>", re.S | re.I)
TAGS = re.compile(r"<[^>]+>")
TOKEN = re.compile(r"file=([A-Za-z0-9+/=]+)")


def _text(fragment: str) -> str:
    return re.sub(r"\s+", " ", htmllib.unescape(TAGS.sub(" ", fragment))).strip(" |\u00a0")


def _date(raw: str) -> str:
    match = re.search(r"\b(\d{2})/(\d{2})/(\d{4})\b", raw or "")
    if not match:
        return ""
    day, month, year = match.groups()
    return f"{year}-{month}-{day}"


# --------------------------------------------------------------------------- #
# bucket helpers
# --------------------------------------------------------------------------- #
def hf(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["hf", *args], capture_output=True, text=True)


def list_shards(bucket: str, panel_idx: int) -> set[int]:
    result = hf("buckets", "list", bucket.rstrip("/"), "--format", "quiet")
    if result.returncode != 0:
        raise RuntimeError(f"checkpoint list failed (exit {result.returncode})")
    done: set[int] = set()
    name = re.compile(rf"h_p{panel_idx:02d}_(\d{{4}})\.parquet")
    for line in result.stdout.splitlines():
        match = name.fullmatch(Path(line.strip()).name)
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
# smoke
# --------------------------------------------------------------------------- #
async def smoke(worker: "Worker", count: int) -> int:
    panel = worker.panel_code()
    print(f"[{TAG}] SMOKE panel_idx={worker.args.panel_idx} count={count}", flush=True)
    started = time.time()
    try:
        rows = await worker.listing(panel)
    except Exception as exc:
        print(
            f"[{TAG}] SMOKE listing failed type={type(exc).__name__} "
            f"after={time.time()-started:.1f}s",
            flush=True,
        )
        return 2
    print(
        f"[{TAG}] SMOKE listing rows={len(rows)} bytes={worker.stats.listing_bytes} "
        f"http={worker.stats.listing_status} in {time.time()-started:.1f}s",
        flush=True,
    )
    if not rows:
        print(f"[{TAG}] SMOKE verdict ok=False reason=empty_listing", flush=True)
        return 2
    picked = rows[:count]
    good = 0
    sizes: list[int] = []
    for row in picked:
        await worker.pace.wait()
        status, body = await worker.pdf(row["pdf_token"])
        magic = body[:8].decode("latin-1") if body else ""
        ok = body.startswith(b"%PDF-")
        good += 1 if ok else 0
        if ok:
            sizes.append(len(body))
        print(
            f"[{TAG}] SMOKE row={row['row_no']} pdf_http={status} "
            f"magic={magic[:5]!r} bytes={len(body)}",
            flush=True,
        )
    verdict = good == len(picked) and good > 0
    sizes.sort()
    print(
        f"[{TAG}] SMOKE verdict ok={verdict} panel_idx={worker.args.panel_idx} "
        f"orders={len(rows)} tried={len(picked)} pdf_ok={good} "
        f"pdf_bytes_min={sizes[0] if sizes else 0} "
        f"pdf_bytes_max={sizes[-1] if sizes else 0}",
        flush=True,
    )
    return 0 if verdict else 2


# --------------------------------------------------------------------------- #
# worker
# --------------------------------------------------------------------------- #
@dataclass
class Stats:
    listing_status: int = 0
    listing_bytes: int = 0
    pdf_ok: int = 0
    pdf_bad: int = 0
    written: int = 0


class Worker:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.base = os.environ["URL_H"].strip().rstrip("/")
        self.path_list = os.environ["PATH_H_LIST"].strip().lstrip("/")
        self.path_pdf = os.environ["PATH_H_PDF"].strip().lstrip("/")
        self.panels = json.loads(os.environ["PANELS_H"])
        self.dates = json.loads(os.environ["DATES_H"])
        self.stats = Stats()
        self.pace = Pace(args.rps)
        self.client: httpx.AsyncClient | None = None

    def panel_code(self) -> str:
        if not 0 <= self.args.panel_idx < len(self.panels):
            raise SystemExit(f"panel index {self.args.panel_idx} outside PANELS_H")
        return str(self.panels[self.args.panel_idx])

    async def open(self) -> None:
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.args.timeout),
            limits=httpx.Limits(max_connections=2, max_keepalive_connections=1),
            follow_redirects=True,
            http2=False,
        )

    async def close(self) -> None:
        if self.client is not None:
            await self.client.aclose()

    def headers(self) -> dict[str, str]:
        return {
            "User-Agent": UA,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": self.base + "/",
        }

    def listing_path(self, panel: str) -> str:
        return (
            self.path_list.replace("{panel}", quote(panel, safe=""))
            .replace("{from}", quote(self.dates["from"], safe=""))
            .replace("{to}", quote(self.dates["to"], safe=""))
        )

    async def listing(self, panel: str) -> list[dict[str, Any]]:
        """One GET, all rows for the panel and window, cookie jar primed."""
        assert self.client is not None
        path = self.listing_path(panel)
        backoff = 2.0
        for attempt in range(5):
            try:
                response = await self.client.get(
                    self.base + "/" + path, headers=self.headers()
                )
                self.stats.listing_status = response.status_code
                self.stats.listing_bytes = len(response.content)
                if response.status_code == 200 and response.content:
                    return self.parse(response.text)
                if response.status_code in (401, 403, 451):
                    raise RuntimeError(f"refused http {response.status_code}")
            except Exception as exc:
                if attempt >= 4:
                    raise
                print(
                    f"[{TAG}] listing attempt={attempt+1} "
                    f"type={type(exc).__name__} retry",
                    flush=True,
                )
            await asyncio.sleep(backoff)
            backoff = min(30.0, backoff * 1.8)
        return []

    @staticmethod
    def parse(body: str) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for fragment in ROW.findall(body):
            if "<th" in fragment.lower():
                continue
            cells = CELL.findall(fragment)
            if len(cells) < 4:
                continue
            token = TOKEN.search(fragment)
            if not token:
                continue
            rows.append(
                {
                    "row_no": len(rows) + 1,
                    "case_no": _text(cells[1]),
                    "party": _text(cells[2]),
                    "order_date": _date(_text(cells[3])),
                    "pdf_token": token.group(1),
                }
            )
        return rows

    @staticmethod
    def decode_token(token: str) -> str:
        """The token is base64 over a base64 path; peel both layers."""
        text = token
        for _ in range(2):
            try:
                decoded = base64.b64decode(text, validate=True).decode("utf-8", "replace")
            except Exception:
                break
            if not decoded or not decoded.isprintable():
                break
            text = decoded
            if text.startswith("/") or text.lower().endswith(".pdf"):
                return text
        return text

    async def pdf(self, token: str) -> tuple[int, bytes]:
        """Same session as the listing; a cold fetch is not allowed."""
        assert self.client is not None
        path = self.path_pdf.replace("{token}", quote(token, safe=""))
        for attempt in range(3):
            try:
                response = await self.client.get(
                    self.base + "/" + path,
                    headers={**self.headers(), "Referer": self.base + "/" + self.path_list.split("?")[0]},
                )
                if response.status_code == 200 and response.content:
                    return response.status_code, response.content
                if response.status_code in (401, 403, 451):
                    return response.status_code, response.content
            except Exception:
                pass
            if attempt < 2:
                await asyncio.sleep(1.5 * (attempt + 1))
        return 0, b""

    async def run(self) -> int:
        panel = self.panel_code()
        started = time.time()
        try:
            rows = await self.listing(panel)
        except Exception as exc:
            print(
                f"[{TAG}] listing failed type={type(exc).__name__} "
                f"after={time.time()-started:.1f}s",
                flush=True,
            )
            return 2
        print(
            f"[{TAG}] panel_idx={self.args.panel_idx} rows={len(rows)} "
            f"bytes={self.stats.listing_bytes} http={self.stats.listing_status}",
            flush=True,
        )
        if not rows:
            print(f"[{TAG}] empty listing; nothing written", flush=True)
            return 0 if self.stats.listing_status == 200 else 2

        bucket = os.environ["HF_BUCKET_H"].strip()
        done = list_shards(bucket, self.args.panel_idx)
        size = max(1, self.args.shard_items)
        chunks = [rows[i : i + size] for i in range(0, len(rows), size)]
        written = 0
        for chunk_no, chunk in enumerate(chunks):
            if chunk_no in done:
                continue
            if time.time() - started >= self.args.runtime_sec:
                print(f"[{TAG}] deadline reached at chunk={chunk_no}", flush=True)
                break
            out: list[dict[str, Any]] = []
            for row in chunk:
                await self.pace.wait()
                status, body = await self.pdf(row["pdf_token"])
                magic = body[:5].decode("latin-1") if body else ""
                ok = body.startswith(b"%PDF-")
                if ok:
                    self.stats.pdf_ok += 1
                else:
                    self.stats.pdf_bad += 1
                out.append(
                    {
                        "panel_code": panel,
                        "chunk": chunk_no,
                        "row_no": row["row_no"],
                        "case_no": row["case_no"],
                        "party": row["party"],
                        "order_date": row["order_date"],
                        "pdf_token": row["pdf_token"],
                        "pdf_path": self.decode_token(row["pdf_token"]),
                        "pdf_status": status,
                        "pdf_magic": magic or None,
                        "pdf_bytes": len(body) if body else 0,
                        "retrieved_at": datetime.now(timezone.utc).isoformat(
                            timespec="seconds"
                        ),
                    }
                )
            name = f"h_p{self.args.panel_idx:02d}_{chunk_no:04d}.parquet"
            path = Path("/tmp") / name
            tmp = path.with_suffix(".parquet.tmp")
            pq.write_table(
                pa.Table.from_pylist(out, schema=SCHEMA),
                tmp,
                compression="zstd",
                compression_level=6,
            )
            os.replace(tmp, path)
            megabytes = path.stat().st_size / (1024 * 1024)
            upload(path, bucket)
            path.unlink(missing_ok=True)
            written += 1
            print(
                f"[{TAG}] {name} rows={len(out)} ok={self.stats.pdf_ok} "
                f"bad={self.stats.pdf_bad} ({megabytes:.2f}MiB) "
                f"elapsed={(time.time()-started)/60:.1f}m",
                flush=True,
            )

        elapsed = time.time() - started
        print(
            f"[{TAG}] done panel_idx={self.args.panel_idx} rows={len(rows)} "
            f"chunks={written} pdf_ok={self.stats.pdf_ok} pdf_bad={self.stats.pdf_bad} "
            f"in {elapsed/60:.1f}m",
            flush=True,
        )
        return 0


class Pace:
    """At most ``rps`` requests per second, one address, one runner."""

    def __init__(self, rps: float) -> None:
        self.rps = rps
        self.next_at = 0.0

    async def wait(self) -> None:
        if self.rps <= 0:
            return
        now = time.monotonic()
        slot = max(now, self.next_at)
        self.next_at = slot + 1.0 / self.rps
        delay = slot - now
        if delay > 0:
            await asyncio.sleep(delay)


def main() -> int:
    global TAG

    parser = argparse.ArgumentParser()
    parser.add_argument("--panel-idx", type=int, default=0)
    parser.add_argument("--shard-items", type=int, default=200)
    parser.add_argument("--rps", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=90.0)
    parser.add_argument("--runtime-sec", type=int, default=19_000)
    parser.add_argument("--smoke", type=int, default=0)
    args = parser.parse_args()

    TAG = f"h{args.panel_idx:02d}"

    async def go() -> int:
        worker = Worker(args)
        await worker.open()
        try:
            if args.smoke:
                return await smoke(worker, args.smoke)
            return await worker.run()
        finally:
            await worker.close()

    return asyncio.run(go())


if __name__ == "__main__":
    sys.exit(main())
