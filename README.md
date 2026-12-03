# Nv2 data updater

**Update leaderboard data** runs on GitHub-hosted Linux runners in
`cfairNv2/nv2-leaderboard-updater` with either public or private visibility.
It keeps the full per-level baseline in a private Cloudflare R2 Standard-storage
bucket and publishes static outputs to a separate GitHub Pages repository.

## Operation

### Manual player CSV export

This workflow requires a private repository because it stores CSVs and
intermediate results as GitHub Actions artifacts.

Open **Actions > Export user-level CSV > Run workflow**, choose the export type,
and start the run. **Player leaderboards** requires an exact username (for
example, `Giant Joe`). **Empty 0th slots** needs no username. When it finishes, use
the **Download CSV artifact** link in its summary, or download the artifact
under **Artifacts**. Extract `player-user-levels.csv` or `empty-0th-levels.csv`
from the download, depending on the selected type.

This separate, manual-only workflow reads the complete active R2 snapshot;
it never writes to R2 or publishes website changes. Player exports make no
game-server requests. Their CSV contains exactly two columns, `Level` and `Place`, one row per matching
user level, sorted 9th to 0th and then by ascending numeric level ID. Names are
matched exactly, ignoring case and surrounding spaces; a repeated player on
one level is counted once at their best row position. Scores never alter places.
The normal excluded-level rule applies, but there is no minimum-board-count
restriction on this export. A player with no matches gets a header-only CSV.
The final CSV remains in the private repository for 30 days.

The export reflects the saved data, including the usual daily recent-ID update
and monthly full refresh. Its logs show the last daily and full update dates.
An unfinished monthly candidate is not used in place of the active snapshot.

The empty-0th export queries the active SQLite snapshot once for successfully
checked user levels whose saved boards are empty. It skips occupied boards,
failed requests, campaign levels and excluded IDs before making live requests.
An empty saved board can also represent an unpublished ID. The export checks
downloadable level data using Scrape3's `getdata.php` endpoint, then rechecks
the leaderboard for each confirmed map to skip levels played since the snapshot.

GitHub splits the candidate IDs into jobs of at most 5,000. Up to four run at
a time, with up to 10 workers and 10 requests per second per job. Their combined
request rate stays within `MAX_REQUESTS_PER_SECOND` (10 by default for export).
Each verification job has a 335-minute timeout. The final job waits for every
part and writes one `Level` column in ascending ID order. Use **Re-run failed
jobs** within seven days to retry a failed part while retaining completed parts.

Individual lookup errors are retried, then counted as unverified and omitted.
The Actions summary reports saved occupied boards skipped, candidates checked,
confirmed empty slots, and omissions due to verification errors. Candidate
IDs and intermediate results expire after seven days. The username field is
ignored for **Empty 0th slots**.

### Automatic and full updates

- Scheduled once daily at 09:00 UTC. The first successful run on each
  America/Chicago calendar day refreshes all 600 campaign boards plus a range
  anchored at H, the highest saved user ID with a nonempty leaderboard:
  **H-999 through H+100, inclusive**, clamped to the six-digit user ID range.
  This is 1000 recent IDs and the next 100. Every ID is fetched again, including
  previous empty/404 results. The next day's H is determined from saved boards.
  IDs that failed on an earlier update are retried too, regardless of their age.
- On the first of each month at 09:00 UTC, the scheduled run starts a monthly
  full scan. Other days perform daily updates and resume an unfinished full
  scan if necessary; they do not start a new monthly refresh. A monthly full
  scan queries **every ID from 001000 through the current working
  upper bound**, including gaps, unpublished IDs, and previously empty boards.
  Each new monthly/manual full scan starts a fresh database. HTTP 404 for a UL
  means no board; temporary HTTP/network errors are retried and preserve data.
- Full scans save progress about every 5 minutes, stop before the Actions time
  limit, and resume their pending IDs on the next scheduled start. This does
  not skip IDs in future full scans; it only resumes the same unfinished scan.
- One-time conversion of the old catalog scan fills all missing IDs through
  its highest known ID while retaining boards already checked in that scan.
  The catalog endpoint and publication dates are no longer used.
- To request a 100% refresh: **Actions > Update leaderboard data > Run workflow >
  mode: full**. If a full scan is underway, this resumes it.
- The optional `full_upper_bound` workflow input extends that full scan through
  a supplied ID while preserving completed work. It applies only to that scan;
  scheduled runs continue to determine their bounds from saved data.
- `daily` forces a fresh daily pull; `preflight` checks setup without saving
  game data or publishing anything; `auto` follows normal scheduling rules.
- `publish` rebuilds and publishes the site using the saved private cloud
  baseline without querying the game server or changing the last daily-fetch
  date. It can finish publication after a deployment interruption or apply a
  data-exclusion rule without scanning the game again.

The downloader uses a rolling queue of 50 concurrent leaderboard workers,
matching Scrape3's download phase, with persistent per-thread HTTP connections.
All requests share a 50-request/second cap; server rate-limit responses pause
all workers before retrying. Every 1000 checked IDs produces a progress line.
Every tenth progress line includes an estimated time remaining based on this
run's measured throughput and pending ID count. It is a scan-time estimate;
final aggregation and website deployment take additional time.

An individual failed request is skipped after retries, logged in the private
database, and retried on the next daily update. Any older cached board is kept;
without an older board, that ID contributes no player stats until it recovers.
New full scans still query every ID, using older boards only as fallbacks when
a fresh request fails. Checked-ID progress includes these recorded attempts.
Twenty consecutive failures stop a run as a likely server outage, preserving
its checkpoint instead of continuing to send failing requests across the range.

Older UL scores remain at their previous values between complete scans.
The complete private baseline retains low-board-count players so their future
public totals can still be counted accurately.

## Public data rules

Only these existing static files can be published:

- `site/metanet_leaderboards.csv`
- `site/user_leaderboards.json`
- `site/user_level_details.json`
- `site/site_metadata.json`

No scraper code, database, credentials, or full UL boards are published.
If `swipenet` appears anywhere on a user-level board (case insensitive), the
entire level is permanently excluded. No player receives any contribution from
that level, and its board, title, author, and failure records are discarded.
Only its ID is retained privately to prevent reintroduction and unnecessary
requests. This rule never applies to Metanet levels. Existing active and
in-progress cloud snapshots are cleaned before an update, and all public
aggregates are rebuilt from the remaining levels. Daily/monthly scans skip
known excluded IDs; those IDs still count as handled when validating a scan
and determining how far discovery has reached.
On a private repository, data-update logs end with `swipenet level count: N`,
the total number of unique excluded IDs across the active baseline and any
in-progress full scan.

All public UL profiles and their lists require at least 10 total UL boards.
The existing frontend automatically excludes these omitted profiles from
rankings and search. Its existing top-1000 rankings and average-place minimum
continue to apply. Elite means fewer than 10 occupied leaderboard slots;
Lone Wolf means exactly one occupied slot. Places are row positions 0 through 9;
scores never determine ties or change the metric calculations.

Updates replace complete level rows. Aggregates are rebuilt from the private
baseline so a changed level cannot be counted twice. HTTP failures preserve
prior data and do not turn failures into empty boards. Failed downloads retain
completed rows and retry pending IDs. A complete scan must verify that every
ID in its saved range has been checked
before replacing the active baseline. Site publication preserves the current
tree and changes only the allowlisted data files. A successful Pages deployment
is verified before the daily run is recorded as successful.

## Setup

1. In Cloudflare R2 create a **Standard** bucket named `nv2-leaderboard-state`.
   Keep public access, r2.dev, and custom public domains disabled.
2. Create an R2 S3 credential with **Object Read & Write**, scoped only to that
   bucket. Enter credentials directly in the updater repository's Actions
   secrets. Never put them in source or chat.
3. For publication, the preferred option is a GitHub App installed **only** on
   `cfairNv2/nv2-metanet-records`, with repository **Contents: Read and write**
   and **Actions: Read-only**. Disable webhooks. Store its private key as an
   Actions secret and its App ID as a variable. Short-lived installation tokens
   are generated and renewed automatically; no personal token renewal is needed.
4. Alternatively use a fine-grained PAT scoped only to the website repository
   with the same permissions. Its expiration must be renewed by the owner.
5. Configure the following Actions secrets and variables, then run `preflight`.
6. After preflight passes, set `UPDATER_ENABLED=true` and manually run `full`.
   Future scheduled starts resume the baseline and then maintain it automatically.

### Repository variables

| Name | Value |
| --- | --- |
| `R2_ENDPOINT` | R2's S3 API endpoint, e.g. `https://ACCOUNT_ID.r2.cloudflarestorage.com` |
| `R2_BUCKET` | `nv2-leaderboard-state` |
| `SITE_APP_ID` | Publishing GitHub App ID (preferred auth) |
| `MAX_REQUESTS_PER_SECOND` | `50` by default, shared across every worker and endpoint |
| `NETWORK_WORKERS` | `50` concurrent leaderboard downloads |
| `UPDATER_ENABLED` | `false` until setup and preflight are complete; `true` enables schedules |

### Repository secrets

| Name | Value |
| --- | --- |
| `R2_ACCESS_KEY_ID` | Bucket-scoped S3 access key ID |
| `R2_SECRET_ACCESS_KEY` | Bucket-scoped S3 secret |
| `SITE_APP_PRIVATE_KEY` | Publishing App's PEM private key (preferred auth) |
| `SITE_PUBLISH_TOKEN` | Optional fine-grained PAT instead of App authentication |

## Storage and cost controls

Only database snapshots are stored in R2, not level images or replay files.
The current manifest retains three previous recovery generations. Unreferenced
snapshots from these expired generations are removed after a successful manifest
switch. A monthly cleanup removes unreferenced uploads older than seven days,
while preserving every snapshot referenced by the current/recovery manifests.
An individual compressed snapshot is capped at 512 MiB before upload.
Actions caches are used for Python packages, not as durable game data.
The updater does not upload game-data artifacts to GitHub Actions. The manual
export uploads its CSV and temporary files containing candidate IDs and check
results. The private SQLite snapshot stays off Actions artifacts.

R2 Standard free allowances cover storage and both operation categories
together. A game-server HTTP request is not an R2 operation. Measure private
snapshot sizes and Actions usage after the first cloud scan; free usage depends
on the account's other projects too. GitHub Actions failure notifications should
be enabled for the repository owner. Schedule delivery can be delayed, so later
starts check the last successful date rather than assuming the earlier start ran.

## Development checks

`python -m unittest discover -s tests -v`

Tests use synthetic data and temporary files; they never fetch the game server
or use a live storage bucket or publishing token.

On a private repository, the optional `scripts/configure_app_secret.py` helper
uses `setup-requirements.txt` and encrypts a newly downloaded App key for
GitHub Actions. For a public repository, enter the App key in Actions secrets
and the App ID in Actions variables.
