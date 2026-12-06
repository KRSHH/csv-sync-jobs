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

## Behaviour shared by both

- **Resumable.** A shard is written to `.tmp`, renamed, uploaded, then deleted locally.
  On start the bucket is listed, existing shards are skipped, and the newest one is
  re-read so a runner stopped mid-shard resumes with no duplicates and no gaps.
- **Polite by construction.** `job_a` spaces request starts at a fixed rate (2.5/s,
  4 in flight per runner) and treats a throttle page as a signal: it pauses, halves the
  rate, retries the same id, and stops cleanly after three throttle events instead of
  burning the runner address. `job_b` runs 8 in flight and slows down only after the
  endpoint actually returns 429/5xx.
- **No silent loss.** Every id produces at least one row. Items with no result carry
  `item_status` / `record_status` of `not_found`, `no_persons`, `empty` or `error`.

## Workflows

`.github/workflows/job_a.yml` (16 slices) and `job_b.yml` (4 slices): `ubuntu-24.04-arm`,
`timeout-minutes: 330`, `fail-fast: false`, one run per dispatch, state in the bucket.

Dispatch with `smoke: 3` for a parse-only check that prints samples and uploads nothing.
