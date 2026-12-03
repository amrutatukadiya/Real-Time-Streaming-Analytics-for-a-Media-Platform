"""Black-box tests against the running backend (python backend/app.py first).
Writes tests/results.csv and tests/results.json."""
import csv, json, time, urllib.request, sys
B = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:5000"

def call(path, body=None, post=True):
    req = urllib.request.Request(B + "/api/" + path, data=json.dumps(body or {}).encode() if post else None,
                                 headers={"Content-Type": "application/json"}, method="POST" if post else "GET")
    return json.load(urllib.request.urlopen(req))
stats = lambda: call("stats", post=False)
def wait(cond, t=30):
    s = time.time()
    while time.time() - s < t:
        if cond(stats()): return True
        time.sleep(0.1)
    return False

results = []
def check(name, scenario, expected, actual, ok):
    results.append(dict(test=name, scenario=scenario, expected=expected, actual=actual, result="PASS" if ok else "FAIL"))

# T1 normal flow
call("reset"); call("generate", {"count": 100}); wait(lambda s: s["processed"] == 100); s = stats()
check("T1 normal", "Send 100 events, consumer running", "processed=100, backlog=0, sum(per-video)=100",
      f"processed={s['processed']}, backlog={s['backlog']}, per-video-sum={sum(v['total'] for v in s['per_video'].values())}",
      s["processed"] == 100 and s["backlog"] == 0 and sum(v["total"] for v in s["per_video"].values()) == 100)
check("T1b archive", "Batches archived", "archived_files>=10 (100 events / batch of 10)", f"archived_files={s['archived_files']}",
      s["archived_files"] >= 10)

# T2 pause + burst + resume (required test)
call("reset"); call("pause"); call("generate", {"count": 500}); time.sleep(1); s = stats()
check("T2a paused backlog", "Pause consumer, burst 500", "processed=0, backlog=500", f"processed={s['processed']}, backlog={s['backlog']}",
      s["processed"] == 0 and s["backlog"] == 500)
call("resume"); wait(lambda s: s["backlog"] == 0 and s["processed"] == 500); s = stats()
check("T2b recovery", "Resume consumer", "backlog=0, processed=500, no loss, recovery time recorded",
      f"backlog={s['backlog']}, processed={s['processed']}, recovery_ms={s['recovery_ms']}",
      s["backlog"] == 0 and s["processed"] == 500 and s["recovery_ms"] is not None)
check("T2c counts", "Per-video totals after recovery", "sum(per-video)=500=sent",
      f"sum={sum(v['total'] for v in s['per_video'].values())}, sent={s['sent']}",
      sum(v["total"] for v in s["per_video"].values()) == s["sent"] == 500)

# T3 failure: poison message
call("reset"); call("generate", {"count": 20}); call("poison"); wait(lambda s: s["backlog"] == 0 and s["processed"] + s["failed"] == 21); s = stats()
check("T3 bad message", "20 valid + 1 malformed", "processed=20, failed=1, consumer keeps running",
      f"processed={s['processed']}, failed={s['failed']}", s["processed"] == 20 and s["failed"] == 1)

json.dump(results, open("tests/results.json", "w"), indent=2)
with open("tests/results.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=results[0].keys()); w.writeheader(); w.writerows(results)
for r in results: print(r["result"], r["test"], "|", r["actual"])
sys.exit(0 if all(r["result"] == "PASS" for r in results) else 1)
