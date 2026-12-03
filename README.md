# Streaming Analytics for a Media Platform (SC3436 Case 4)

Synthetic viewer events -> SQS queue -> batch consumer -> per-video stats + S3 archive, with a live dashboard.

## Run
```bash
pip install flask            # boto3 only needed for Floci mode
python backend/app.py        # open http://localhost:5000
python tests/run_tests.py    # in a 2nd terminal; writes tests/results.csv + results.json
```
**Floci mode (real AWS SDK calls to a local endpoint):** start Floci (https://floci.io) then
`pip install boto3 && USE_FLOCI=1 FLOCI_ENDPOINT=http://localhost:4566 python backend/app.py`
(dummy credentials `test/test` are hard-coded). The dashboard header shows which mode is active.

## Status of cloud integration (be honest in viva)
Floci could not be installed in the build environment (no network). The submitted evidence was captured in
**SIMULATION mode** (in-memory queue + local folder, labelled on the dashboard). `FlociSQS`/`FlociS3`
in `backend/queues.py` are written but **not tested against a live Floci** - get instructor approval for
simulation, or run Floci mode on your machine and add its screenshots/logs.
Not modelled: SQS visibility timeout, redrive/DLQ policy, FIFO ordering.

## Layout
`backend/app.py` API + consumer · `backend/queues.py` queue/archive backends · `frontend/index.html` dashboard ·
`tests/` scripts + results · `docs/architecture.png` · `evidence/` screenshots · `PROMPT.md` · `CODE_EXPLANATION.md`

## Test results (tests/results.csv)
| Test | Expected | Actual | Result |
|---|---|---|---|
| T1 normal, 100 events | processed=100, backlog=0 | processed=100, backlog=0, sum=100 | PASS |
| T1b archive | >=10 files | 10 files | PASS |
| T2a pause + burst 500 | processed=0, backlog=500 | processed=0, backlog=500 | PASS |
| T2b resume | backlog=0, processed=500, recovery time | backlog=0, processed=500, recovery=184 ms | PASS |
| T2c counts | sum=sent=500 | 500 = 500 | PASS |
| T3 malformed message | processed=20, failed=1 | processed=20, failed=1 | PASS |

Screenshots: `evidence/01_normal.png`, `02_failure_paused_backlog.png`, `03_recovered.png`.
Dashboard is plain HTML/JS (an "equivalent web interface") rather than React.
