# csv-sync-jobs

Generic batch sync utility. Endpoints, destinations and credentials are supplied at
runtime through repository secrets; nothing in this repository names a source.

## Workers

**`job_a.py`** — paged HTML detail + roster worker.
Reads a newline-delimited id list from object storage, takes one slice of it, and for each
id fetches the summary page (`<base>/company/x/<id>`). It follows the roster page
(`<base>/people/x/<id>`) **only** when the summary advertises more people than it shows
(`View All N ...` with `N > 5`), which removes roughly two thirds of the requests.
Rows are zstd Parquet, 1000 items per file, `a_s<slice>_<shard>.parquet`.

**`job_b.py`** — id-range JSON worker.
Sweeps `1..max_id`, `POST {"projectId": id}` per request, and stores the full response
object (`payload`, JSON text) plus a few lifted scalars (registration number, dates,
state, fees, units). Rows are zstd Parquet, 2500 ids per file, `b_s<slice>_<shard>.parquet`.

**`job_c.py`** — URL-batch binary fetcher and bundler.
Reads a gzipped `id \t url \t opts` manifest from object storage, fetches one file per
record (GET, or POST with an optional scraped session token), verifies magic bytes, and
packs 150 files or 100 MB into an uncompressed `.tar` plus a sha256 sidecar. Bundles are
named `c_s<slice>_<bundle>.tar` / `.json`, uploaded immediately, and removed locally.
Resume is sidecar-driven: every id already present in an uploaded sidecar is skipped.

**`job_d.py`** — single-request link worker.
One page per item (`<base>/<item_id>`), and the linked people are read from **two
independent surfaces on that page**: the visible table of person links and the escaped
flight payload (`"promoters":[{"…"}]`). Both are merged, so a page that drops either one
still yields its identifiers. Every person is stored unmasked with name, appointment date
and status; an item that links nobody still writes one row with a null person and an
`item_status` of `missing` / `no_people` / `error`.
Rows are zstd Parquet, 500 items per block, `d_b<block>.parquet`.
`--repair N` reads every stored block, collects up to N items whose status is `error`, and
re-fetches them into `d_r<n>.parquet`, so a fast-but-lossy pass is recoverable rather than
final. In-flight width matters more than it looks: the same host answered 8 in flight with
**zero** failures and 32 in flight with **three-quarters** of a block rejected, so the
default is 10 per runner.

**`job_e.py`** — id-range JSON detail worker.
One GET per id. The whole response object is kept as `payload` and the scalars worth
querying are lifted beside it. An id that answers with an empty object is recorded as
`empty`; an id that never answers is `error`.
Rows are zstd Parquet, 500 ids per block, `e_b<block>.parquet`.

**`job_f.py`** — paged HTML table worker.
One GET per page (`<base>?page=<n>`), 20 records per page in the live register. Names,
status, region, registration number and date, sector, contact person, mobile, email and
address are lifted per row. The register states its own row total on every page, and that
number is printed as a coverage percentage; each block is also checked for a contiguous
sequence range before it is written. A page that answers 200 with zero parsable rows is
retried once and then the block is abandoned **unwritten**, so an empty shell can never be
stored as data.
Rows are zstd Parquet, 50 pages per block, `f_b<block>.parquet`.

**`job_g.py`** — signed-request office-bearer roster worker.
The API needs a session id, then a per-request `AESGCM` signature over
`session + "###" + request_id` with the nonce prepended. Both keys, every path template and
the field map arrive as secrets, so no endpoint or field name is spelled in this repository.
A record is read from the full surface first and the thin surface as a fallback; a refusal
on the full surface degrades to the thin one instead of stopping the run, and only a refusal
on **both** counts as an address-level pause (backoff, session refresh, retry).
`--spine-pages N` enumerates the register into the queue object first; `--smoke N` probes
every surface and then reads N records end to end.
Rows are zstd Parquet, 100 records per block, `g_b<block>.parquet`.

## Behaviour shared by all of them

- **Resumable, with shard names that do not depend on the run.** Blocks are numbered by
  absolute position in the queue (or the id/page space), never by slice. A later wave with
  a different `start`/`end` or a different runner count reuses every finished block and
  never writes a duplicate, because the bucket is listed on start and stored block numbers
  are skipped. Each file is written to `.tmp`, renamed, uploaded, then deleted locally.
- **A half-written block is never stored.** A block is flushed only when every item in it
  was attempted, so a name can never assert data that is not there. A runner stopped by its
  deadline or by a block loses at most the current block, and a rerun redoes exactly it.
- **Throttling is handled in place.** A 429 halves the request rate and retries the same
  item with jittered exponential backoff; a 403/451 streak stops the run cleanly with all
  finished blocks already uploaded.
- **No silent loss.** Every item produces at least one row with an explicit
  `item_status` / `record_status`, and rows that carry no person keep a null person column.
- **Zero trust on empty answers.** A 200 that parses to nothing is treated as an error,
  not as "no records", wherever the source can answer that way.

## Workflows

`job_a.yml` (16 slices) and `job_b.yml` (4 slices) run on `ubuntu-24.04-arm`,
`timeout-minutes: 330`, `fail-fast: false`, one run per dispatch, state in the bucket.
`job_c.yml` runs 20 slices over the URL manifest with `slice_start` / `slice_count`.

`job_d.yml`, `job_e.yml`, `job_f.yml` and `job_g.yml` each take `slices` and a `smoke`
count. The plan job turns `smoke` into a single-runner matrix, so one dispatch with
`smoke: 20` exercises a single runner and uploads nothing, and the same dispatch with
`smoke: 0` fans out.

`job_d.yml` additionally takes `start_idx` / `end_idx` as **global queue positions**, so a
wave can be widened without touching code:

```bash
# first 200k of the queue, 20 runners
gh workflow run job_d.yml -f start_idx=0 -f end_idx=200000 -f slices=20
# the remainder, same command shape
gh workflow run job_d.yml -f start_idx=200000 -f end_idx=0 -f slices=20
# recover items a lossy pass left behind
gh workflow run job_d.yml -f repair=20000 -f slices=20
```

`job_g.yml` takes `spine_pages` to (re)build its queue object first (`-1` skips it, `0`
walks every page).

All four use `concurrency: cancel-in-progress: false`, so a second dispatch queues behind
a running wave instead of killing it.
