"""Queue + archive backends.

Two interchangeable implementations of the same tiny interface:

* LocalSQS / LocalS3  -> SIMULATION (pure Python, no AWS). Used when Floci is not running.
* FlociSQS / FlociS3  -> real AWS SDK (boto3) calls against a local Floci endpoint
                         with dummy credentials. Used when USE_FLOCI=1.

SQS visibility timeout, DLQ redrive policies etc. are NOT modelled (simulated scope only).
"""
import json, os, threading, time, uuid
from collections import deque


class LocalSQS:
    mode = "SIMULATION (in-memory queue, not AWS)"

    def __init__(self):
        self._q, self._lock = deque(), threading.Lock()

    def send_batch(self, bodies):
        with self._lock:
            for b in bodies:
                self._q.append(b)

    def receive(self, max_n=10):
        with self._lock:
            out = []
            while self._q and len(out) < max_n:
                out.append((str(uuid.uuid4()), self._q.popleft()))  # (receipt, body)
            return out

    def delete(self, receipts):  # already removed on receive in simulation
        pass

    def depth(self):
        with self._lock:
            return len(self._q)


class LocalS3:
    mode = "SIMULATION (local folder, not AWS S3)"

    def __init__(self, root):
        self.root = root
        os.makedirs(root, exist_ok=True)

    def put(self, key, text):
        p = os.path.join(self.root, key)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w") as f:
            f.write(text)

    def count(self):
        return sum(len(f) for _, _, f in os.walk(self.root))


class FlociSQS:
    """Real SQS API calls to a local Floci endpoint (e.g. http://localhost:4566)."""
    mode = "FLOCI (local AWS SQS emulator via boto3)"

    def __init__(self, endpoint, name="viewer-events"):
        import boto3
        self.c = boto3.client("sqs", endpoint_url=endpoint, region_name="us-east-1",
                              aws_access_key_id="test", aws_secret_access_key="test")
        self.url = self.c.create_queue(QueueName=name)["QueueUrl"]
        self.c.purge_queue(QueueUrl=self.url)

    def send_batch(self, bodies):
        for i in range(0, len(bodies), 10):  # SQS max batch = 10
            chunk = bodies[i:i + 10]
            self.c.send_message_batch(QueueUrl=self.url, Entries=[
                {"Id": str(j), "MessageBody": b} for j, b in enumerate(chunk)])

    def receive(self, max_n=10):
        r = self.c.receive_message(QueueUrl=self.url, MaxNumberOfMessages=min(max_n, 10))
        return [(m["ReceiptHandle"], m["Body"]) for m in r.get("Messages", [])]

    def delete(self, receipts):
        for rh in receipts:
            self.c.delete_message(QueueUrl=self.url, ReceiptHandle=rh)

    def depth(self):
        a = self.c.get_queue_attributes(QueueUrl=self.url,
                                        AttributeNames=["ApproximateNumberOfMessages"])
        return int(a["Attributes"]["ApproximateNumberOfMessages"])


class FlociS3:
    mode = "FLOCI (local AWS S3 emulator via boto3)"

    def __init__(self, endpoint, bucket="viewer-archive"):
        import boto3
        self.c = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
                              aws_access_key_id="test", aws_secret_access_key="test")
        self.bucket = bucket
        self.c.create_bucket(Bucket=bucket)

    def put(self, key, text):
        self.c.put_object(Bucket=self.bucket, Key=key, Body=text.encode())

    def count(self):
        r = self.c.list_objects_v2(Bucket=self.bucket)
        return r.get("KeyCount", 0)
