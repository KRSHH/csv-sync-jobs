#!/usr/bin/env python3
"""Signed-request office-bearer roster worker.

Nothing about the source lives in this file: the base URL, every path
template, the field names and both cryptographic constants arrive as
environment variables.

Env:
  URL_G         base URL of the JSON API (trailing slash optional)
  PATH_G_SYSID  path that returns a session id, no signature required
  PATH_G_CAPT    path that returns a challenge, ``{code}`` / ``{id}`` decrypted
  PATH_G_LIST    search path, placeholders ``{code}`` ``{cid}`` ``{page}`` ``{size}``
  PATH_G_VIEW    per-record path, placeholder ``{id}``
  PATH_G_ALT     optional second per-record path, placeholder ``{id}``
  PATH_G_COUNT   optional cheap counts path, used by the smoke probe
  KEY_G_SIGN    signature key (symmetric)
  KEY_G_ENC     challenge/field key (symmetric)
  CONFIG_G      JSON field map, see ``FieldMap`` below
  QUEUE_G       ``hf://buckets/.../<file>.txt.gz``, ``<id>\\t<title>\\t<group>``
  HF_BUCKET_G   ``hf://buckets/.../<folder>`` shard destination
  HF_TOKEN      credential

Auth: fetch a session id, then sign every request as
``AESGCM(key=KEY_G_SIGN, nonce=iv, plaintext=session + "###" + request_id)``
with ``iv`` prepended. All of it is computed here, none of it is stored.

Layout: ``g_b<block:06d>.parquet``, ``--shard-items`` records per file, zstd 6,
written atomically and uploaded before the local copy is dropped. Block numbers
are absolute queue positions, so a shard name is independent of which runner
wrote it; the bucket is listed on start and finished blocks are skipped. Slice
``k`` of ``n`` takes the blocks whose number is ``k mod n``.

Sweep modes: ``--spine-pages N`` enumerates the register and rewrites the queue
object (0 = every page); the default mode consumes the queue; ``--smoke N``
probes every endpoint and then reads N records end to end.

Throttling: a refused signed request answers 401/403 with an empty body. That
is a temporary address-level pause, not a credential failure, so the worker
pauses, refreshes its session and retries; a long streak stops the run cleanly
with every finished block already stored.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import gzip
import json
import os
import random
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

UA = (
    "Mozilla/5.0 (X11; Linux aarch64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

SCHEMA = pa.schema(
    [
        ("item_id", pa.string()),
        ("item_name", pa.string()),
        ("item_status", pa.string()),
        ("record_status", pa.string()),
        ("http_status", pa.int32()),
        ("surface", pa.string()),
        ("group_name", pa.string()),
        ("district", pa.string()),
        ("reg_no", pa.string()),
        ("reg_date", pa.string()),
        ("address", pa.string()),
        ("pincode", pa.string()),
        ("member_index", pa.int32()),
        ("member_count", pa.int32()),
        ("member_name", pa.string()),
        ("member_role", pa.string()),
        ("payload", pa.string()),
        ("retrieved_at", pa.string()),
    ]
)

TAG = "g00"


# --------------------------------------------------------------------------- #
# field map
# --------------------------------------------------------------------------- #
@dataclass
class FieldMap:
    """Key names come from CONFIG_G; every one has a structural fallback."""

    id: str = "id"
    title: str = "name"
    members: str = "members"
    member_name: str = "name"
    member_role: str = "role"
    list_rows: str = ""
    list_pages: str = ""
    captcha_code: str = "code"
    captcha_id: str = "id"

    @classmethod
    def load(cls) -> "FieldMap":
        raw = os.environ.get("CONFIG_G", "").strip()
        if not raw:
            return cls()
        try:
            data = json.loads(raw)
        except ValueError:
            print(f"[{TAG}] CONFIG_G is not valid JSON; using structural detection", flush=True)
            return cls()
        known = {key: value for key, value in data.items() if key in cls.__dataclass_fields__}
        return cls(**known)


def find_list(node: Any, depth: int = 0) -> list[dict[str, Any]] | None:
    """First list of objects anywhere in a response, whatever wrapper holds it."""
    if depth > 4:
        return None
    if isinstance(node, list):
        if node and all(isinstance(entry, dict) for entry in node[:5]):
            return node
        return None
    if isinstance(node, dict):
        for value in node.values():
            found = find_list(value, depth + 1)
            if found:
                return found
    return None


def find_int(node: Any, key: str, depth: int = 0) -> int:
    if not key or depth > 5:
        return 0
    if isinstance(node, dict):
        value = node.get(key)
        if isinstance(value, int):
            return value
        if isinstance(value, str) and value.isdigit():
            return int(value)
        for child in node.values():
            found = find_int(child, key, depth + 1)
            if found:
                return found
    elif isinstance(node, list):
        for child in node[:3]:
            found = find_int(child, key, depth + 1)
            if found:
                return found
    return 0


def _first(node: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        value = node.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return None


def _text(value: Any) -> str | None:
    if value is None:
        return None
    text = re.sub(r"\s+", " ", str(value)).strip(" |\u00a0\t")
    return text or None


ROLE_KEYS = ("role", "designation", "position", "post")


def _members(record: dict[str, Any], fm: FieldMap) -> list[dict[str, Any]]:
    block = record.get(fm.members)
    if isinstance(block, list):
        return [entry for entry in block if isinstance(entry, dict)]
    # Structural fallback. The role key is checked against every spelling a
    # roster uses, because a single wrong guess ("role" on a surface that says
    # "designation") returns [] and gets banked as a genuine thin record.
    wanted = {fm.member_role, *ROLE_KEYS}
    for value in record.values():
        if isinstance(value, list) and value and isinstance(value[0], dict):
            keys = set(value[0])
            if len(keys) <= 5 and any(
                isinstance(entry.get(key), str)
                for entry in value[:3]
                for key in wanted
            ):
                return [entry for entry in value if isinstance(entry, dict)]
    return []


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
        match = re.fullmatch(r"g_b(\d{6})\.parquet", Path(line.strip()).name)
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
# signed client
# --------------------------------------------------------------------------- #
class Refused(Exception):
    """The address is paused: empty 401/403 on a correctly signed request."""


class Auth:
    def __init__(self, base: str, timeout: float):
        self.base = base.rstrip("/") + "/"
        self.timeout = timeout
        self.sign_key = os.environ["KEY_G_SIGN"].strip().encode()
        self.enc_key = os.environ["KEY_G_ENC"].strip().encode()
        self.path_sysid = os.environ["PATH_G_SYSID"].strip().lstrip("/")
        self.path_captcha = os.environ.get("PATH_G_CAPT", "").strip().lstrip("/")
        self.system_id = ""
        self.system_at = 0.0
        self.client: httpx.AsyncClient | None = None

    @staticmethod
    def request_id() -> str:
        return base64.b16encode(os.urandom(8)).decode().lower()

    def decrypt(self, blob: str) -> str:
        raw = base64.b64decode(blob)
        return AESGCM(self.enc_key).decrypt(raw[:12], raw[12:], None).decode()

    def headers(self, signed: bool) -> dict[str, str]:
        base = {
            "User-Agent": UA,
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Origin": self.base.rstrip("/"),
            "Referer": self.base,
            "channel": "WEB",
        }
        request_id = self.request_id()
        base["requid"] = request_id
        if not signed:
            base["sysid"] = "-1"
            return base
        iv = os.urandom(12)
        plaintext = f"{self.system_id}###{request_id}".encode()
        ciphertext = AESGCM(self.sign_key).encrypt(iv, plaintext, None)
        base["signature"] = base64.b64encode(iv + ciphertext).decode()
        base["sysid"] = self.system_id
        return base

    async def session(self, force: bool = False) -> str:
        assert self.client is not None
        if self.system_id and not force and time.time() - self.system_at < 600:
            return self.system_id
        for attempt in range(1, 5):
            try:
                response = await self.client.get(
                    self.base + self.path_sysid,
                    headers=self.headers(signed=False),
                )
                if response.status_code == 200:
                    body = response.json()
                    for key, value in body.items():
                        if "id" in key.lower() and isinstance(value, str) and value.isdigit():
                            self.system_id = value
                            self.system_at = time.time()
                            return value
            except Exception:
                pass
            await asyncio.sleep(1.5 * attempt)
        raise RuntimeError("session_unavailable")

    async def get(self, path: str) -> tuple[int, str]:
        """One signed GET. Raises Refused on an empty 401/403."""
        assert self.client is not None
        await self.session()
        response = await self.client.get(self.base + path.lstrip("/"), headers=self.headers(True))
        if response.status_code in (401, 403):
            raise Refused(f"http {response.status_code}")
        return response.status_code, response.text

    async def challenge(self) -> tuple[str, str]:
        assert self.client is not None
        await self.session()
        response = await self.client.get(
            self.base + self.path_captcha, headers=self.headers(True)
        )
        if response.status_code in (401, 403):
            raise Refused(f"http {response.status_code}")
        body = response.json()
        return self.decrypt(body[FieldMap.load().captcha_code]), str(
            body[FieldMap.load().captcha_id]
        )


# --------------------------------------------------------------------------- #
# rate control
# --------------------------------------------------------------------------- #
class Pace:
    def __init__(self, rps: float) -> None:
        self.rps = rps
        self.next_at = 0.0

    def slow(self) -> None:
        self.rps = max(0.2, self.rps * 0.7)

    async def wait(self) -> None:
        if self.rps <= 0:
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
    thin: int = 0
    members: int = 0
    failed: int = 0
    refused: int = 0
    bytes: int = 0
    paused: float = 0.0


class Stop(Exception):
    pass


# --------------------------------------------------------------------------- #
# parsing
# --------------------------------------------------------------------------- #
def record_rows(
    item: tuple[str, str, str],
    record: dict[str, Any],
    fm: FieldMap,
    surface: str,
    status: int,
    raw: str,
) -> list[dict[str, Any]]:
    item_id, queued_title, group = item
    retrieved_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    title = _text(record.get(fm.title)) or _text(queued_title)
    members = _members(record, fm)
    base = {
        "item_id": item_id,
        "item_name": title,
        "item_status": None,
        "record_status": "ok" if members else ("thin" if surface == "thin" else "no_members"),
        "http_status": status,
        "surface": surface,
        "group_name": group or None,
        "district": _text(record.get("distrctName")) or _text(record.get("districtName")),
        "reg_no": _text(record.get("registrationNo")),
        "reg_date": _text(record.get("registrationDate")),
        "address": _text(record.get("address")),
        "pincode": _text(record.get("pincode")),
        "member_index": None,
        "member_count": len(members),
        "member_name": None,
        "member_role": None,
        "payload": raw[:120_000],
        "retrieved_at": retrieved_at,
    }
    if not members:
        return [base]
    rows: list[dict[str, Any]] = []
    for index, member in enumerate(members):
        row = dict(base)
        row["member_index"] = index
        row["member_name"] = _text(_first(member, (fm.member_name, "name", "memberName")))
        row["member_role"] = _text(_first(member, (fm.member_role, *ROLE_KEYS)))
        rows.append(row)
    return rows


def error_row(item: tuple[str, str, str], status: str, http: int, note: str = "") -> dict[str, Any]:
    return {
        "item_id": item[0],
        "item_name": _text(item[1]),
        "item_status": None,
        "record_status": status,
        "http_status": http,
        "surface": None,
        "group_name": item[2] or None,
        "district": None,
        "reg_no": None,
        "reg_date": None,
        "address": None,
        "pincode": None,
        "member_index": None,
        "member_count": None,
        "member_name": None,
        "member_role": None,
        "payload": note[:2_000] or None,
        "retrieved_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


# --------------------------------------------------------------------------- #
# worker
# --------------------------------------------------------------------------- #
class Worker:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.fm = FieldMap.load()
        self.path_view = os.environ["PATH_G_VIEW"].strip().lstrip("/")
        self.path_alt = os.environ.get("PATH_G_ALT", "").strip().lstrip("/")
        self.path_list = os.environ.get("PATH_G_LIST", "").strip().lstrip("/")
        self.path_count = os.environ.get("PATH_G_COUNT", "").strip().lstrip("/")
        self.auth = Auth(os.environ["URL_G"].strip(), args.timeout)
        self.pace = Pace(args.rps)
        self.stats = Stats()
        self.stop = False
        self.refused_streak = 0
        self.deadline = 0.0

    async def open(self) -> None:
        self.auth.client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.args.timeout),
            limits=httpx.Limits(max_connections=4, max_keepalive_connections=2),
            follow_redirects=True,
            http2=False,
        )
        self.deadline = time.time() + self.args.max_runtime_sec
        await self.auth.session()

    async def close(self) -> None:
        if self.auth.client is not None:
            await self.auth.client.aclose()

    async def pause(self, reason: str) -> None:
        wait = min(180.0, 45.0 * (2 ** min(self.refused_streak, 2)))
        self.stats.paused += wait
        print(
            f"[{TAG}] refused ({reason}) -> pause {wait:.0f}s, refreshing session",
            flush=True,
        )
        await asyncio.sleep(wait)
        await self.auth.session(force=True)
        self.pace.slow()

    async def view(self, item: tuple[str, str, str]) -> list[dict[str, Any]]:
        """One record: full surface first, thin surface as a fallback."""
        attempts = 0
        while True:
            if time.time() >= self.deadline:
                raise Stop()
            await self.pace.wait()
            attempts += 1
            best: list[dict[str, Any]] | None = None
            refused = False
            full_refused = False
            for path, label in ((self.path_view, "full"), (self.path_alt, "thin")):
                if not path:
                    continue
                try:
                    status, text = await self.auth.get(
                        path.replace("{id}", quote(item[0], safe=""))
                    )
                except Refused:
                    refused = True
                    if label == "full":
                        full_refused = True
                    continue
                except Exception:
                    # A dropped keep-alive is not a refusal; let the outer
                    # attempt loop retry the item instead of killing the slice.
                    continue
                if status == 404:
                    best = best or [error_row(item, "missing", 404)]
                    continue
                if status >= 400:
                    continue
                try:
                    body = json.loads(text)
                except ValueError:
                    continue
                if isinstance(body, dict) and isinstance(body.get("data"), dict):
                    body = body["data"]
                if not isinstance(body, dict):
                    continue
                rows = record_rows(item, body, self.fm, label, status, text)
                if rows[0]["record_status"] == "ok":
                    self.refused_streak = 0
                    return rows
                # A memberless answer only means "this NGO has no members" when
                # the surface that actually carries members answered. A member
                # sketch from the alternate surface, taken while the primary was
                # refused, must never be written: it is indistinguishable from a
                # real thin record and would be permanent. Retry instead.
                if label == "thin" and full_refused:
                    continue
                best = best or rows
            if best is not None:
                return best
            if refused:
                self.stats.refused += 1
                self.refused_streak += 1
                if self.refused_streak >= 6:
                    raise Stop()
                await self.pause("all surfaces refused")
                continue
            self.stats.failed += 1
            if attempts >= 3:
                return [error_row(item, "error", 0, "no usable response")]
            await asyncio.sleep(2.0 * attempts)

    async def run(self, blocks: list[tuple[int, list[tuple[str, str, str]]]], bucket: str) -> None:
        started = time.time()
        planned = sum(len(items) for _, items in blocks)
        print(f"[{TAG}] blocks={len(blocks)} items={planned} rps={self.pace.rps}", flush=True)
        written = 0
        for block_no, items in blocks:
            if self.stop or time.time() >= self.deadline:
                break
            rows: list[dict[str, Any]] = []
            complete = True
            for item in items:
                try:
                    got = await self.view(item)
                    rows.extend(got)
                    self.stats.items += 1
                    self.stats.members += sum(1 for row in got if row["member_name"])
                    if got and got[0]["record_status"] == "ok":
                        self.stats.ok += 1
                        self.refused_streak = 0
                except Stop:
                    self.stop = True
                    complete = False
                    break
                except Exception:
                    self.stats.failed += 1
                    self.stats.items += 1
                    rows.append(error_row(item, "error", 0, "worker exception"))
                if self.stats.items % 25 == 0:
                    elapsed = time.time() - started
                    print(
                        f"[{TAG}] items={self.stats.items}/{planned} "
                        f"records={self.stats.ok} members={self.stats.members} "
                        f"rate={self.stats.items/elapsed:.2f}/s refused={self.stats.refused}",
                        flush=True,
                    )
            if self.stop or not complete:
                print(f"[{TAG}] block {block_no} discarded (incomplete)", flush=True)
                break
            name = f"g_b{block_no:06d}.parquet"
            path = Path("/tmp") / name
            tmp = path.with_suffix(".parquet.tmp")
            pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), tmp,
                           compression="zstd", compression_level=6)
            os.replace(tmp, path)
            size = path.stat().st_size / (1024 * 1024)
            upload(path, bucket)
            path.unlink(missing_ok=True)
            written += 1
            print(f"[{TAG}] {name} ok ({len(rows)} rows, {size:.2f}MiB)", flush=True)

        elapsed = time.time() - started
        print(
            f"[{TAG}] done blocks={written} items={self.stats.items} records={self.stats.ok} "
            f"members={self.stats.members} failed={self.stats.failed} "
            f"refused={self.stats.refused} paused={self.stats.paused/60:.1f}m "
            f"in {elapsed/60:.1f}m" + (" (stopped)" if self.stop else ""),
            flush=True,
        )

    # ------------------------------------------------------------------ #
    # spine
    # ------------------------------------------------------------------ #
    async def spine(self, pages: int, size: int, destination: str) -> list[tuple[str, str, str]]:
        """Enumerate the register into a queue object and return it.

        A previous partial queue is merged first, so a transient disconnect
        never discards finished pages.  The destination is rewritten only
        when every requested page was read; anything short of that raises and
        leaves the old object untouched.
        """
        collected: dict[str, tuple[str, str, str]] = {}
        if destination and not self.args.dry_run:
            existing = load_queue(destination)
            for item in existing:
                collected[item[0]] = item
            if existing:
                print(f"[{TAG}] spine resumed with {len(existing)} queued ids", flush=True)
        page = self.args.spine_start
        end = self.args.spine_end
        total_pages = 0
        while True:
            if pages and page >= pages:
                break
            if end and page >= end:
                break
            if total_pages and page >= total_pages:
                break
            if time.time() >= self.deadline:
                print(f"[{TAG}] spine deadline at page={page}", flush=True)
                break
            attempts = 0
            while True:
                attempts += 1
                try:
                    code, cid = await self.auth.challenge()
                    path = (
                        self.path_list.replace("{code}", quote(code, safe=""))
                        .replace("{cid}", quote(cid, safe=""))
                        .replace("{page}", str(page))
                        .replace("{size}", str(size))
                    )
                    status, text = await self.auth.get(path)
                    if status >= 400:
                        raise RuntimeError(f"http {status}")
                    body = json.loads(text)
                    rows = find_list(body.get(self.fm.list_rows)) if self.fm.list_rows else None
                    rows = rows or find_list(body)
                    page_total = find_int(body, self.fm.list_pages)
                    if page_total:
                        total_pages = page_total
                    if not rows:
                        raise RuntimeError("empty_page")
                    for entry in rows:
                        item_id = _text(entry.get(self.fm.id)) or ""
                        if not item_id:
                            continue
                        collected[item_id] = (
                            item_id,
                            _text(entry.get(self.fm.title)) or "",
                            _text(entry.get("stateName")) or "",
                        )
                    print(
                        f"[{TAG}] spine page={page} rows={len(rows)} total_ids={len(collected)} "
                        f"pages={total_pages}",
                        flush=True,
                    )
                    break
                except Refused as exc:
                    self.stats.refused += 1
                    self.refused_streak += 1
                    if self.refused_streak >= 6:
                        raise Stop()
                    await self.pause(str(exc))
                except Exception as exc:
                    if attempts >= 8:
                        print(
                            f"[{TAG}] spine page={page} failed after {attempts}: "
                            f"{type(exc).__name__}",
                            flush=True,
                        )
                        raise RuntimeError(f"spine_page_{page}_failed")
                    await asyncio.sleep(min(30.0, 2.0 * attempts) + random.random())
            page += 1

        expected = end if end else (pages if pages else total_pages)
        if not expected or page < expected:
            raise RuntimeError(f"spine_incomplete pages={page}/{expected}")

        items = list(collected.values())
        if items and destination and not self.args.dry_run:
            local = Path("/tmp/queue_g.txt.gz")
            with gzip.open(local, "wt", encoding="utf-8") as handle:
                for item_id, title, group in items:
                    handle.write(f"{item_id}\t{title}\t{group}\n")
            for attempt in range(1, 6):
                result = hf("buckets", "cp", str(local), destination)
                if result.returncode == 0:
                    break
                time.sleep(2 * attempt)
            else:
                raise RuntimeError("queue_upload_failed")
            local.unlink(missing_ok=True)
            print(f"[{TAG}] spine wrote {len(items)} ids to the queue object", flush=True)
        return items


# --------------------------------------------------------------------------- #
# queue / plan
# --------------------------------------------------------------------------- #
def load_queue(uri: str) -> list[tuple[str, str, str]]:
    local = Path("/tmp/queue_g_in.txt.gz")
    for attempt in range(1, 6):
        result = hf("buckets", "cp", uri, str(local))
        if result.returncode == 0 and local.exists() and local.stat().st_size:
            break
        time.sleep(2 * attempt)
    else:
        return []
    items: list[tuple[str, str, str]] = []
    with gzip.open(local, "rt", encoding="utf-8", errors="replace") as handle:
        for line in handle:
            parts = line.rstrip("\n").split("\t")
            if parts and parts[0].strip():
                items.append(
                    (
                        parts[0].strip(),
                        parts[1].strip() if len(parts) > 1 else "",
                        parts[2].strip() if len(parts) > 2 else "",
                    )
                )
    local.unlink(missing_ok=True)
    return items


def plan(total: int, size: int, slices: int, index: int) -> list[tuple[int, list[int]]]:
    out: list[tuple[int, list[int]]] = []
    for block in range(-(-total // size)):
        if block % slices != index:
            continue
        out.append((block, list(range(block * size, min(total, (block + 1) * size)))))
    return out


# --------------------------------------------------------------------------- #
# smoke
# --------------------------------------------------------------------------- #
async def smoke(worker: Worker, count: int, queue_uri: str, page_size: int) -> int:
    print(f"[{TAG}] SMOKE probe start", flush=True)
    probes: list[tuple[str, bool]] = []

    if worker.path_count:
        try:
            status, text = await worker.auth.get(worker.path_count)
            print(f"[{TAG}] probe counts http={status} body={text[:160]!r}", flush=True)
            probes.append(("counts", status == 200))
        except Exception as exc:
            print(f"[{TAG}] probe counts failed: {type(exc).__name__}", flush=True)
            probes.append(("counts", False))

    try:
        code, cid = await worker.auth.challenge()
        print(f"[{TAG}] probe challenge ok code_len={len(code)}", flush=True)
        probes.append(("challenge", True))
        status, text = await worker.auth.get(
            worker.path_list.replace("{code}", quote(code, safe=""))
            .replace("{cid}", quote(cid, safe=""))
            .replace("{page}", "0")
            .replace("{size}", str(page_size))
        )
        body = json.loads(text) if status == 200 else {}
        rows = (find_list(body.get(worker.fm.list_rows)) if worker.fm.list_rows else None) or find_list(body)
        print(
            f"[{TAG}] probe search http={status} rows={len(rows or [])} "
            f"pages={find_int(body, worker.fm.list_pages)}",
            flush=True,
        )
        probes.append(("search", status == 200 and bool(rows)))
    except Exception as exc:
        print(f"[{TAG}] probe search failed: {type(exc).__name__}: {exc}", flush=True)
        probes.append(("search", False))

    items = load_queue(queue_uri)
    if items:
        print(f"[{TAG}] SMOKE queue items={len(items)}", flush=True)
    else:
        print(f"[{TAG}] SMOKE queue empty, building one page in memory", flush=True)
        worker.deadline = time.time() + 900
        items = await worker.spine(1, page_size, "")
        if items:
            print(f"[{TAG}] SMOKE spine gave {len(items)} ids", flush=True)

    if not items:
        print(f"[{TAG}] SMOKE verdict ok=False reason=no_queue", flush=True)
        return 2

    picked = items[:count]
    good = 0
    members = 0
    surfaces: dict[str, int] = {}
    for item in picked:
        try:
            rows = await worker.view(item)
        except Stop:
            print(f"[{TAG}] SMOKE stopped on refusal", flush=True)
            break
        head = rows[0]
        named = [row for row in rows if row["member_name"]]
        members += len(named)
        surfaces[head["surface"] or "-"] = surfaces.get(head["surface"] or "-", 0) + 1
        if head["record_status"] == "ok":
            good += 1
        print(
            f"[{TAG}] SMOKE record record={head['record_status']} "
            f"surface={head['surface']} members={len(named)} "
            f"roles={[row['member_role'] for row in named[:4]]}",
            flush=True,
        )

    await worker.close()
    ok = good > 0 and members > 0
    print(
        f"[{TAG}] SMOKE verdict ok={ok} tried={len(picked)} records={good} members={members} "
        f"surfaces={surfaces} refused={worker.stats.refused} probes={probes}",
        flush=True,
    )
    return 0 if ok else 2


# --------------------------------------------------------------------------- #
# main
# --------------------------------------------------------------------------- #
def main() -> int:
    global TAG

    parser = argparse.ArgumentParser()
    parser.add_argument("--slice-idx", type=int, default=0)
    parser.add_argument("--total-slices", type=int, default=1)
    parser.add_argument("--shard-items", type=int, default=100)
    parser.add_argument("--rps", type=float, default=0.9)
    parser.add_argument("--page-size", type=int, default=1000)
    parser.add_argument("--timeout", type=float, default=45.0)
    parser.add_argument("--max-runtime-sec", type=int, default=19_000)
    parser.add_argument("--spine-pages", type=int, default=-1, help="0 = every page, -1 = off")
    parser.add_argument("--spine-start", type=int, default=0)
    parser.add_argument("--spine-end", type=int, default=0)
    parser.add_argument("--spine-part-idx", type=int, default=-1)
    parser.add_argument("--smoke", type=int, default=0)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    TAG = f"g{args.slice_idx:02d}"
    bucket = os.environ["HF_BUCKET_G"].strip()
    queue_uri = os.environ["QUEUE_G"].strip()
    spine_dest = queue_uri
    if args.spine_part_idx >= 0:
        parts = os.environ.get("QUEUE_G_PARTS", "").strip()
        if not parts:
            raise SystemExit("QUEUE_G_PARTS missing for a spine part")
        spine_dest = f"{parts.rstrip('/')}/g_spine_{args.spine_part_idx:02d}.txt.gz"

    async def go() -> int:
        worker = Worker(args)
        await worker.open()
        try:
            if args.smoke:
                return await smoke(worker, args.smoke, queue_uri, args.page_size)
            if args.spine_pages >= 0:
                await worker.spine(args.spine_pages, args.page_size, spine_dest)
                return 0
            items = load_queue(queue_uri)
            if not items:
                print(f"[{TAG}] queue object missing; run --spine-pages first", flush=True)
                return 3
            done = list_shards(bucket)
            blocks = plan(len(items), args.shard_items, args.total_slices, args.slice_idx)
            todo = [
                (no, [items[i] for i in idxs])
                for no, idxs in blocks
                if no not in done
            ]
            print(
                f"[{TAG}] queue={len(items)} stored={len(done)} blocks={len(blocks)} "
                f"todo={len(todo)} records={sum(len(b) for _, b in todo)}",
                flush=True,
            )
            if not todo:
                print(f"[{TAG}] nothing left to do", flush=True)
                return 0
            if args.dry_run:
                for no, chunk in todo:
                    print(f"[{TAG}] dry-run block={no} items={len(chunk)} first={chunk[0][0]}",
                          flush=True)
                return 0
            await worker.run(todo, bucket)
            return 0
        finally:
            await worker.close()

    return asyncio.run(go())


if __name__ == "__main__":
    sys.exit(main())
