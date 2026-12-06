#!/usr/bin/env python3
"""Generic URL-batch binary fetcher + bundler.

Every source detail lives in the encrypted queue object and in Actions
secrets; this file contains no source-specific strings.

Queue object (gzipped, one record per line, tab separated):

    <id> \t <url> \t <opts-b64>

``opts-b64`` is urlsafe base64 of a compact JSON object, optional:

    m   method, "GET" (default) or "POST"
    d   form body dict for POST
    t   optional bootstrap URL; its ``_token`` field is scraped and injected
        into ``d`` as ``_token`` (refreshed automatically on 419)
    r   optional Referer header

Output: ``<prefix>/<tag>_s<slice:02d>_<bundle:04d>.tar`` holding the fetched
files, plus a sibling ``.json`` sidecar with per-file size and sha256.  A
bundle is closed at ``--bundle-items`` files or ``--bundle-bytes``, whichever
comes first.  Bytes are verified against their magic before they enter a
bundle, and local files are deleted after upload.

Resumable: on start the destination is listed, this slice's sidecars are
downloaded, and every id already stored is skipped.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import gzip
import hashlib
import io
import json
import os
import random
import re
import subprocess
import sys
import tarfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

UA = (
    "Mozilla/5.0 (X11; Linux aarch64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

MAGIC = {"pdf": b"%PDF", "zip": b"PK\x03\x04"}

TAG = "c00"


# --------------------------------------------------------------------------- #
# queue
# --------------------------------------------------------------------------- #
@dataclass
class Item:
    id: str
    url: str
    opts: dict[str, Any]


def hf(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["hf", *args], capture_output=True, text=True)


def load_queue(remote: str) -> list[Item]:
    local = Path("/tmp/queue_c.txt.gz")
    for attempt in range(1, 6):
        result = hf("buckets", "cp", remote, str(local))
        if result.returncode == 0 and local.exists() and local.stat().st_size:
            break
        time.sleep(2 * attempt)
    else:
        raise RuntimeError("queue_download_failed")

    items: list[Item] = []
    with gzip.open(local, "rt", encoding="utf-8", errors="replace") as handle:
        for line in handle:
            line = line.rstrip("\n")
            if not line:
                continue
            parts = line.split("\t")
            if len(parts) < 2:
                continue
            item_id, url = parts[0].strip(), parts[1].strip()
            opts: dict[str, Any] = {}
            if len(parts) > 2 and parts[2].strip():
                raw = parts[2].strip()
                try:
                    opts = json.loads(
                        base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)).decode()
                    )
                except Exception:
                    opts = {}
            if item_id and url:
                items.append(Item(item_id, url, opts))
    local.unlink(missing_ok=True)
    print(f"[{TAG}] queue items={len(items)}", flush=True)
    return items


# --------------------------------------------------------------------------- #
# rate control / stats
# --------------------------------------------------------------------------- #
class Pace:
    """Full speed until the host pushes back, then multiplicative backoff."""

    def __init__(self) -> None:
        self.rps = 0.0
        self.next_at = 0.0
        self.clean = 0

    def punish(self) -> None:
        self.rps = max(0.5, (self.rps or 10.0) * 0.5)
        self.clean = 0

    def reward(self) -> None:
        self.clean += 1
        if self.rps and self.clean >= 200:
            self.clean = 0
            self.rps *= 1.25
            if self.rps >= 25:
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
    items: int = 0
    ok: int = 0
    blocked: int = 0
    failed: int = 0
    retries: int = 0
    bytes: int = 0


class Stop(Exception):
    """Raised when the host has clearly blocked this runner."""


# --------------------------------------------------------------------------- #
# fetcher
# --------------------------------------------------------------------------- #
class Fetcher:
    def __init__(self, workers: int, timeout: float, expect: str):
        self.workers = workers
        self.timeout = timeout
        self.expect = expect
        self.magic = MAGIC.get(expect, b"")
        self.pace = Pace()
        self.stats = Stats()
        self.token = ""
        self.blocked_streak = 0
        self.deadline = 0.0
        self.client: httpx.AsyncClient | None = None

    def headers(self, opts: dict[str, Any]) -> dict[str, str]:
        headers = {
            "User-Agent": UA,
            "Accept": "application/pdf,application/octet-stream,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        }
        referer = str(opts.get("r") or "").strip()
        if referer:
            headers["Referer"] = referer
        return headers

    async def bootstrap(self, url: str) -> None:
        assert self.client is not None
        for attempt in range(1, 4):
            try:
                response = await self.client.get(url, headers={"User-Agent": UA})
                match = re.search(
                    r'name="_token"\s+value="([^"]+)"', response.text, flags=re.I
                )
                if response.status_code == 200 and match:
                    self.token = match.group(1)
                    print(f"[{TAG}] session token ok", flush=True)
                    return
            except Exception:
                pass
            await asyncio.sleep(1.5 * attempt)
        print(f"[{TAG}] session token unavailable", flush=True)

    async def one(self, item: Item, attempts: int = 4) -> tuple[bytes, str] | None:
        assert self.client is not None
        opts = item.opts
        method = str(opts.get("m") or "GET").upper()
        data = dict(opts.get("d") or {})
        token_url = str(opts.get("t") or "").strip()
        if method == "POST" and token_url and not self.token:
            await self.bootstrap(token_url)

        backoff = 2.0
        for _ in range(attempts):
            if time.time() >= self.deadline:
                raise Stop()
            await self.pace.wait()
            body = dict(data)
            if token_url:
                body["_token"] = self.token
            try:
                if method == "POST":
                    response = await self.client.post(
                        item.url, data=body, headers=self.headers(opts)
                    )
                else:
                    response = await self.client.get(
                        item.url, headers=self.headers(opts)
                    )
                code = response.status_code
                if code in (408, 425, 429, 500, 502, 503, 504):
                    self.stats.retries += 1
                    if code == 429:
                        self.pace.punish()
                    await asyncio.sleep(backoff + random.random())
                    backoff = min(30.0, backoff * 2)
                    continue
                if code == 419 and token_url:
                    self.token = ""
                    await self.bootstrap(token_url)
                    continue
                if code >= 400:
                    self.stats.failed += 1
                    if code in (401, 403, 407, 451):
                        self.note_block()
                    return None

                content = response.content
                if not content:
                    self.stats.failed += 1
                    return None
                content_type = (response.headers.get("content-type") or "").lower()
                if self.magic and not content.startswith(self.magic):
                    self.stats.failed += 1
                    if "html" in content_type or content[:1] in (b"<", b"\n", b" "):
                        self.note_block()
                    else:
                        await asyncio.sleep(backoff + random.random())
                        backoff = min(30.0, backoff * 2)
                    continue
                self.blocked_streak = 0
                self.pace.reward()
                return content, self.guess_ext(content)
            except Stop:
                raise
            except Exception:
                self.stats.retries += 1
                await asyncio.sleep(backoff + random.random())
                backoff = min(30.0, backoff * 2)
        self.stats.failed += 1
        return None

    def note_block(self) -> None:
        self.blocked_streak += 1
        self.stats.blocked += 1
        if self.blocked_streak >= 6:
            print(f"[{TAG}] blocked streak limit hit, stopping cleanly", flush=True)
            raise Stop()

    def guess_ext(self, content: bytes) -> str:
        if self.expect:
            return self.expect
        if content.startswith(b"%PDF"):
            return "pdf"
        if content.startswith(b"PK\x03\x04"):
            return "zip"
        if content[:1] in (b"{", b"["):
            return "json"
        return "bin"


# --------------------------------------------------------------------------- #
# bundling
# --------------------------------------------------------------------------- #
def safe(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("._")
    return cleaned[:120] or "item"


def list_prefix(prefix: str) -> set[str]:
    result = hf("buckets", "list", prefix.rstrip("/"), "--format", "quiet")
    if result.returncode != 0:
        print(f"[{TAG}] list failed: {result.stderr.strip()[-200:]}", flush=True)
        return set()
    return {Path(line.strip()).name for line in result.stdout.splitlines() if line.strip()}


def upload(local: Path, prefix: str) -> None:
    destination = f"{prefix.rstrip('/')}/{local.name}"
    for attempt in range(1, 6):
        if hf("buckets", "cp", str(local), destination).returncode == 0:
            return
        time.sleep(2 * attempt)
    raise RuntimeError(f"upload_failed:{local.name}")


def stored(prefix: str, slice_idx: int) -> tuple[set[str], set[int]]:
    pattern = re.compile(rf"{re.escape(TAG)}_s{slice_idx:02d}_(\d{{4}})\.json")
    names = [n for n in list_prefix(prefix) if pattern.fullmatch(n)]
    ids: set[str] = set()
    indexes: set[int] = set()
    for name in sorted(names):
        indexes.add(int(pattern.fullmatch(name).group(1)))
        local = Path("/tmp") / f"side_{name}"
        if hf("buckets", "cp", f"{prefix.rstrip('/')}/{name}", str(local)).returncode != 0:
            continue
        try:
            side = json.loads(local.read_text())
            ids.update(entry["id"] for entry in side.get("files", []))
        except Exception:
            pass
        finally:
            local.unlink(missing_ok=True)
    return ids, indexes


def write_bundle(
    entries: list[tuple[str, bytes, str]], name: str
) -> tuple[Path, Path, dict[str, Any]]:
    tar_path = Path("/tmp") / f"{name}.tar"
    part = Path("/tmp") / f"{name}.tar.part"
    files: list[dict[str, Any]] = []
    with tarfile.open(part, "w") as archive:
        for item_id, blob, ext in entries:
            arc = f"{safe(item_id)}.{ext}"
            info = tarfile.TarInfo(arc)
            info.size = len(blob)
            info.mtime = int(time.time())
            info.mode = 0o644
            archive.addfile(info, io.BytesIO(blob))
            files.append(
                {
                    "id": item_id,
                    "path": arc,
                    "bytes": len(blob),
                    "sha256": hashlib.sha256(blob).hexdigest(),
                }
            )
    os.replace(part, tar_path)
    side = {
        "bundle": name,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "files": files,
        "count": len(files),
        "bytes": sum(f["bytes"] for f in files),
    }
    side_path = Path("/tmp") / f"{name}.json"
    side_path.write_text(json.dumps(side, separators=(",", ":")))
    return tar_path, side_path, side


# --------------------------------------------------------------------------- #
# run
# --------------------------------------------------------------------------- #
async def run(args: argparse.Namespace) -> int:
    global TAG
    TAG = f"c{args.slice_idx:02d}"

    items = load_queue(os.environ["QUEUE_C"].strip())
    base_prefix = os.environ["HF_BUCKET_C"].strip().rstrip("/")
    prefix = base_prefix

    mine = items[args.slice_idx :: args.total_slices]
    if args.smoke:
        mine = mine[: args.smoke]
        prefix = f"{base_prefix}/_smoke"
    print(f"[{TAG}] slice items={len(mine)} of {len(items)}", flush=True)

    done: set[str] = set()
    used: set[int] = set()
    if not args.smoke and not args.force:
        done, used = stored(prefix, args.slice_idx)
        print(f"[{TAG}] resume ids={len(done)} bundles={len(used)}", flush=True)

    todo = [item for item in mine if item.id not in done]
    print(f"[{TAG}] remaining={len(todo)}", flush=True)
    if not todo:
        return 0

    fetcher = Fetcher(args.workers, args.timeout, args.expect)
    fetcher.deadline = time.time() + args.max_runtime_sec
    fetcher.client = httpx.AsyncClient(
        timeout=httpx.Timeout(args.timeout),
        limits=httpx.Limits(
            max_connections=args.workers + 4,
            max_keepalive_connections=args.workers,
            keepalive_expiry=30,
        ),
        follow_redirects=True,
        http2=False,
        headers={"User-Agent": UA},
    )

    bootstrap_url = next(
        (str(i.opts["t"]) for i in todo if i.opts.get("t")), ""
    )
    if bootstrap_url:
        await fetcher.bootstrap(bootstrap_url)

    chunks = [
        todo[i : i + args.bundle_items] for i in range(0, len(todo), args.bundle_items)
    ]
    print(f"[{TAG}] bundles={len(chunks)} items/per={args.bundle_items}", flush=True)

    stop = False
    packed = 0
    made = 0
    started = time.time()

    for offset, chunk in enumerate(chunks):
        if stop or time.time() >= fetcher.deadline:
            break
        index = max(used) + 1 + offset if used else offset
        results: dict[int, tuple[bytes, str] | None] = {}

        async def fetch_one(pos: int, item: Item) -> None:
            try:
                results[pos] = await fetcher.one(item)
            except Stop:
                results[pos] = None
                raise

        tasks = [asyncio.create_task(fetch_one(p, item)) for p, item in enumerate(chunk)]
        try:
            await asyncio.gather(*tasks)
        except Stop:
            stop = True
        finally:
            for task in tasks:
                task.cancel()
        fetcher.stats.items += len(chunk)

        entries: list[tuple[str, bytes, str]] = []
        missed: list[str] = []
        size = 0
        for pos, item in enumerate(chunk):
            got = results.get(pos)
            if got is None:
                missed.append(item.id)
                continue
            blob, ext = got
            if entries and size + len(blob) > args.bundle_bytes:
                missed.append(item.id)
                continue
            entries.append((item.id, blob, ext))
            size += len(blob)
            fetcher.stats.ok += 1
            fetcher.stats.bytes += len(blob)

        if not entries:
            print(f"[{TAG}] bundle {index} empty missed={len(missed)}", flush=True)
            if stop:
                break
            continue

        name = f"{TAG}_s{args.slice_idx:02d}_{index:04d}"
        tar_path, side_path, side = write_bundle(entries, name)
        if args.dry_run:
            print(f"[{TAG}] dry-run {name} files={side['count']} mb={side['bytes']/1e6:.1f}", flush=True)
            tar_path.unlink(missing_ok=True)
            side_path.unlink(missing_ok=True)
            packed += side["count"]
            made += 1
            continue
        upload(tar_path, prefix)
        upload(side_path, prefix)
        packed += side["count"]
        made += 1
        tar_path.unlink(missing_ok=True)
        side_path.unlink(missing_ok=True)

        elapsed = time.time() - started
        print(
            f"[{TAG}] {name} files={side['count']} missed={len(missed)} "
            f"mb={side['bytes']/1e6:.1f} total={packed} "
            f"rate={packed/elapsed if elapsed else 0:.2f}/s",
            flush=True,
        )
        if stop:
            break

    await fetcher.client.aclose()
    elapsed = time.time() - started
    print(
        f"[{TAG}] done bundles={made} files={packed} ok={fetcher.stats.ok} "
        f"blocked={fetcher.stats.blocked} failed={fetcher.stats.failed} "
        f"retries={fetcher.stats.retries} mb={fetcher.stats.bytes/1e6:.1f} "
        f"in {elapsed/60:.1f}m",
        flush=True,
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--slice-idx", type=int, required=True)
    parser.add_argument("--total-slices", type=int, required=True)
    parser.add_argument("--bundle-items", type=int, default=150)
    parser.add_argument("--bundle-bytes", type=int, default=100_000_000)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--timeout", type=float, default=90.0)
    parser.add_argument("--expect", default="pdf", choices=["pdf", "zip", "bin"])
    parser.add_argument("--max-runtime-sec", type=int, default=19_000)
    parser.add_argument("--smoke", type=int, default=0)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    sys.exit(main())
