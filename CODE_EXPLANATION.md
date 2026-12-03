# Code explanation: `consume_once()` in backend/app.py

1. `queue.receive(BATCH_SIZE)` pulls up to 10 messages (SQS's max per call). Empty -> return 0 so the loop sleeps.
2. Each body is parsed and validated (known video, known type, has event_id). A bad message is appended to
   `dead_letter` and `failed += 1`, then `continue` - so one poison message never stops the consumer.
3. Under `lock`, an `event_id` already in `seen_ids` is skipped (idempotency; SQS is at-least-once, so
   duplicates would otherwise inflate counts). Otherwise the per-video counter and `processed` increase.
4. `queue.delete(receipts)` runs only after processing (delete-after-process = at-least-once delivery).
5. Valid events are archived as `processed/batch-NNNNNN.json`.
6. Recovery time: `/api/resume` stamps `pause_started`; the first batch after which backlog == 0 stores the elapsed ms.

**Pause behaviour:** `consumer_loop` just sleeps while `paused` is True, so messages accumulate in the queue
(backlog grows) and nothing is lost; on resume the loop drains it batch by batch.

**Likely live change:** change `BATCH_SIZE` (backlog drains with fewer/more batches - recovery ms changes),
or add a new event type: add it to `EVENT_TYPES` and a column in `index.html`.
