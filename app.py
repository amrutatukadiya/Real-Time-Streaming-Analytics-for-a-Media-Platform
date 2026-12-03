"""Real-time streaming analytics for a media platform (Case 4) - local prototype.

Flow: dashboard -> POST /api/generate -> queue (SQS) -> consumer thread (batches of N)
      -> per-video stats + archive batch file (S3) -> dashboard polls /api/stats
All data is synthetic.  Run:  python backend/app.py   (http://localhost:5000)
"""
import json, os, random, threading, time, uuid
from collections import Counter, defaultdict
from flask import Flask, jsonify, request, send_from_directory

from queues import LocalSQS, LocalS3, FlociSQS, FlociS3

BASE = os.path.dirname(os.path.abspath(__file__))
app = Flask(__name__, static_folder=os.path.join(BASE, "..", "frontend"), static_url_path="")

if os.environ.get("USE_FLOCI") == "1":
    EP = os.environ.get("FLOCI_ENDPOINT", "http://localhost:4566")
    queue, archive = FlociSQS(EP), FlociS3(EP)
else:
    queue, archive = LocalSQS(), LocalS3(os.path.join(BASE, "..", "archive"))

VIDEOS = ["V101-Space-Docu", "V102-Cooking-Show", "V103-Cricket-Highlights", "V104-Tech-Review"]
EVENT_TYPES = ["play", "pause", "buffer", "complete"]
BATCH_SIZE = 10
TICK = float(os.environ.get("TICK", "0.2"))  # seconds between consumer polls

lock = threading.Lock()
state = {
    "paused": False, "sent": 0, "processed": 0, "failed": 0, "batches": 0,
    "per_video": defaultdict(Counter), "seen_ids": set(), "dead_letter": [],
    "last_batch_ms": 0, "recovery_ms": None, "pause_started": None,
}


def consume_once():
    """Process ONE batch. Returns number of messages handled."""
    msgs = queue.receive(BATCH_SIZE)
    if not msgs:
        return 0
    good, receipts = [], []
    t0 = time.time()
    for receipt, body in msgs:
        receipts.append(receipt)
        try:
            e = json.loads(body)
            assert e["video_id"] in VIDEOS and e["type"] in EVENT_TYPES and e["event_id"]
        except Exception:                                # poison message -> dead-letter list
            with lock:
                state["failed"] += 1
                state["dead_letter"].append(body[:80])
            continue
        with lock:
            if e["event_id"] in state["seen_ids"]:       # idempotency: ignore duplicates
                continue
            state["seen_ids"].add(e["event_id"])
            state["per_video"][e["video_id"]][e["type"]] += 1
            state["processed"] += 1
        good.append(e)
    queue.delete(receipts)
    with lock:
        state["batches"] += 1
        n = state["batches"]
    if good:
        archive.put(f"processed/batch-{n:06d}.json", json.dumps(good))
    with lock:
        state["last_batch_ms"] = round((time.time() - t0) * 1000, 1)
        if state["recovery_ms"] is None and state["pause_started"] and queue.depth() == 0 \
                and not state["paused"]:
            state["recovery_ms"] = round((time.time() - state["pause_started"]) * 1000)
    return len(msgs)


def consumer_loop():
    while True:
        if state["paused"]:
            time.sleep(TICK); continue
        if consume_once() == 0:
            time.sleep(TICK)


threading.Thread(target=consumer_loop, daemon=True).start()


@app.route("/")
def index():
    return app.send_static_file("index.html")


@app.post("/api/generate")
def generate():
    n = max(1, min(int((request.json or {}).get("count", 10)), 5000))
    bodies = [json.dumps({"event_id": str(uuid.uuid4()), "video_id": random.choice(VIDEOS),
                          "type": random.choice(EVENT_TYPES), "user": f"u{random.randint(1, 500)}",
                          "ts": time.time()}) for _ in range(n)]
    queue.send_batch(bodies)
    with lock:
        state["sent"] += n
    return jsonify(sent=n)


@app.post("/api/poison")
def poison():  # failure injection: malformed message
    queue.send_batch(["{not valid json"])
    with lock:
        state["sent"] += 1
    return jsonify(ok=True)


@app.post("/api/pause")
def pause():
    with lock:
        state["paused"] = True
    return jsonify(paused=True)


@app.post("/api/resume")
def resume():
    with lock:
        state["paused"] = False
        state["pause_started"] = time.time()
        state["recovery_ms"] = None
    return jsonify(paused=False)


@app.post("/api/reset")
def reset():
    while queue.receive(10):
        pass
    with lock:
        state.update(paused=False, sent=0, processed=0, failed=0, batches=0, seen_ids=set(),
                     dead_letter=[], last_batch_ms=0, recovery_ms=None, pause_started=None)
        state["per_video"] = defaultdict(Counter)
    return jsonify(ok=True)


@app.get("/api/stats")
def stats():
    with lock:
        pv = {v: dict(c) | {"total": sum(c.values())} for v, c in state["per_video"].items()}
        return jsonify(
            mode=queue.mode, archive_mode=archive.mode, paused=state["paused"],
            sent=state["sent"], processed=state["processed"], failed=state["failed"],
            backlog=queue.depth(), batches=state["batches"], archived_files=archive.count(),
            last_batch_ms=state["last_batch_ms"], recovery_ms=state["recovery_ms"],
            per_video=pv, dead_letter=state["dead_letter"][-5:], batch_size=BATCH_SIZE)


if __name__ == "__main__":
    print("Queue:", queue.mode, "| Archive:", archive.mode)
    app.run(port=int(os.environ.get("PORT", 5000)), threaded=True)
