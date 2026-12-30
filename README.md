# Radar Sentinel

**A small opportunity radar that runs once and stops.**

Scans Hacker News and a public RSS/Atom feed for game jams, hackathons,
creator programs and grants. Writes concise English/Chinese Markdown briefs.
Only previously unseen matching records enter a new brief.

Python 3.10+ standard library only. Linux/POSIX (`fcntl` locking).
No AI calls, database, package installation, worker or internal scheduler.

## Quickstart — completely offline

From this directory:

    python3 -m unittest -v
    python3 agent.py run --fixture
    python3 agent.py run --fixture

In a fresh data directory the fixture runs should report two new records,
then zero. All fixture opportunities are synthetic. Fixture runs never
contact public sources or Box, even if live credentials are configured.

Inspect:

    cat radar-data/fixture/index.md
    cat radar-data/fixture/briefs/*.md

To open the local read-only dashboard:

    python3 agent.py serve --fixture

Visit http://127.0.0.1:8080/ and stop the service with Ctrl+C.
For an authorized POST demo, set `RADAR_TOKEN` before starting the service.

## Live one-shot

    python3 agent.py run

This makes real public HTTP requests. A fresh installation can produce
zero matches. No sample data is substituted for failed or empty sources.

State and briefs live under `radar-data/live/`. Fixture state is entirely
separate. Repeat a live run to retry pending Box deliveries, including when
there are no new opportunities.

The default input URLs are:

- HN: `https://hn.algolia.com/api/v1/search_by_date?tags=story&hitsPerPage=200`
- Fly.io changelog RSS: `https://fly.io/changelog.xml` (verified live; the earlier itch.io candidate returned 404)

The HN request samples recent stories, not exhaustive history. Set
`RADAR_FEED_URL` to another verified HTTPS itch.io or Fly.io RSS/Atom
feed if you prefer. HTML landing pages are rejected, not scraped.

Each run requests one page from each source. Matching is deterministic
and case-insensitive against titles and available short descriptions.
HN identity uses the story object ID; feed identity uses the normalized
HTTP(S) link, removing common tracking parameters but preserving meaningful
query strings. Equal titles alone do not cause deduplication. Different
sources can legitimately describe the same event.

## Environment

| Variable | Meaning |
|---|---|
| `RADAR_DIR` | Private writable data directory; default `./radar-data` |
| `RADAR_HN_URL` | Full HTTPS HN Algolia search_by_date URL |
| `RADAR_FEED_URL` | Full HTTPS feed URL on itch.io or fly.io |
| `RADAR_TOKEN` | Manual-run bearer secret; 32–256 URL-safe characters |
| `BOX_UPLOAD_URL` | Exact trusted Sprite gateway upload endpoint supplied by Muse |
| `BOX_FOLDER_ID` | Decimal Box destination folder ID supplied by the user |

Use a private persistent directory, not a publicly served directory.
Do not commit credentials or put them in command-line arguments.
There is no `.env` loader. Use the deployment environment's secret facility.

## Authorized manual demo

For local development, generate an ephemeral token in a private shell:

    export RADAR_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
    python3 agent.py serve --fixture

From another private shell provisioned with the same token:

    curl -fsS http://127.0.0.1:8080/health
    printf 'Authorization: Bearer %s\n' "$RADAR_TOKEN" | curl -fsS -H @- -X POST http://127.0.0.1:8080/run

Remove `--fixture` for the live service. Optional arguments:
`--host 127.0.0.1 --port 8080`. Non-loopback binding requires a token.
Without a token, the default loopback service is read-only.

Routes:

- `GET /` — public, asset-free status dashboard with recent brief links.
- `GET /health` — process health only; does not trigger a scan.
- `GET /briefs/<known-name>.md` — recorded brief as plain text.
- `POST /run` — empty request body; exact bearer authorization required.

Use HTTPS for any external trigger. The dashboard and briefs are readable
without authentication, so only use public-source material. No directory
listing, secret display, browser-side credentials or GET-triggered runs.
The HTTP listener blocks waiting for requests; it has no scan timer or
periodic work. Do not run it unless the deployment needs HTTP wake/requests.

A completed POST returns JSON including errors, even if an upstream failed.
Overlapping runs return 409. A storage failure returns 503. The CLI returns
0 for a clean run, 1 for reported input/Box errors, 2 for a local failure
and 3 for an already-running scan. Unconfigured Box is a supported
local-only live operation, with a durable pending queue.

## Box handoff

Muse must confirm the exact connector contract and provide the full
`BOX_UPLOAD_URL`, including any connection identifier and actual upload
path. There is deliberately no guessed gateway route in the code.

Only HTTP(S) endpoints with the exact host `sprite.internal` are accepted.
No credentials, ports, query strings, redirects or alternate hosts.
The request is multipart POST with JSON `attributes` containing `name`
and `parent.id`, followed by the Markdown `file` part. The connector
handles OAuth; Radar never accepts or sends a raw Box bearer token.

`seen.json` is the atomic source of truth, including the exact brief bytes
and pending status. It is committed before upload. Local Markdown files
and the index can be reconstructed on the next run. File names are
deterministic for the committed content.

Up to three pending files are attempted per run. An accepted upload needs
a valid Box file entry with matching name, folder, byte length and SHA-1
metadata. A 409 is accepted only for `item_name_in_use` with exactly one
fully matching conflict. SHA-1 is used solely for Box metadata compatibility;
the stored filename includes SHA-256 of the brief.

Missing conflict metadata, a different file, unexpected gateway responses
or transport errors leave the brief pending. Check connector compatibility
rather than assuming success. Do not change the destination while a queue
is pending unless intentionally redirecting those deliveries.

The fake connector exists only in the offline tests, through dependency
injection. It is not a runtime configuration or an upload claim.

## Sprites deployment handoff — Muse

Target submission deadline: **2027-01-02 16:00 Beijing (08:00 UTC)**.

1. Handle account signup, eligibility and the no-card welcome credit.
   Verify current pricing and available credit before creating resources.
2. Place these files on one Sprite with Python 3.10+ and a writable,
   persistent `RADAR_DIR`. No Managed Postgres or Fly Machines.
3. Run the offline tests and the two fixture commands. Confirm filesystem
   persistence across an actual Sprite sleep/wake cycle.
4. Run one live scan and inspect the JSON source diagnostics. Verify the
   chosen feed and replace its URL if needed.
5. Complete Box OAuth externally. Verify the connector's actual route,
   multipart contract and response metadata. Configure the two Box
   variables privately. Check a real delivery and retry behavior.
6. Prefer a supported dashboard/platform schedule executing
   `python3 agent.py run` as a one-shot, then let the Sprite sleep.
   If that facility is unavailable, use an authorized external HTTPS POST
   through a verified platform wake/service configuration. Confirm actual
   wake behavior; merely starting a Python listener does not establish it.
7. Capture before/after counts and real evidence for the submission.
   Clearly distinguish any synthetic demo from live results. Stop test
   services and avoid polling health checks or long interactive sessions.

**Budget:** no user money; use at most the available $1 no-card welcome
credit. Estimate only:

    cost ≈ runs × active seconds/run × applicable compute rate
           + metered storage + egress + any other platform charges

Measure real active time, sleep behavior, storage and current rates.
Leave headroom below the credit, use platform spending safeguards if
available, and stop before the allowance is exhausted. No billing amount,
successful deployment, working wake trigger or real Box upload is claimed.
Actual usage and billing remain pending deployment verification.
