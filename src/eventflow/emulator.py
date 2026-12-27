"""Optional loopback-only Pub/Sub emulator transport into the durable local inbox."""

import asyncio
import base64
import json
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from eventflow.cli import DEMO_SETTINGS, REFERENCE
from eventflow.engine import drain
from eventflow.reporting import report
from eventflow.storage import initialize, publish
from eventflow.synthetic import build_scenario


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("Emulator HTTP redirects are disabled")


class PubSubEmulator:
    def __init__(self, endpoint: str):
        url = urlsplit(endpoint)
        if (
            url.scheme != "http"
            or url.hostname not in {"127.0.0.1", "localhost"}
            or not url.port
            or url.username
            or url.password
            or url.path not in {"", "/"}
            or url.query
            or url.fragment
        ):
            raise ValueError("Only explicit loopback HTTP emulator endpoints are supported")
        self.endpoint = endpoint.rstrip("/")
        self.http = build_opener(ProxyHandler({}), NoRedirect())

    def request(self, method: str, path: str, body: dict | None = None) -> dict:
        if not path.startswith("projects/eventflow-local/") or ".." in path or "?" in path:
            raise ValueError("Only EventFlow local emulator resource paths are supported")
        request = Request(
            self.endpoint + "/v1/" + path,
            method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
        )
        with self.http.open(request, timeout=10) as response:
            return json.loads(response.read() or b"{}")


async def smoke(endpoint: str, workspace: Path) -> dict:
    if workspace.exists():
        raise FileExistsError("Emulator smoke workspace must be new")
    client = PubSubEmulator(endpoint)
    workspace.mkdir(parents=True)
    suffix = uuid.uuid4().hex
    topic = f"projects/eventflow-local/topics/eventflow-{suffix}"
    subscription = f"projects/eventflow-local/subscriptions/eventflow-{suffix}"
    database = workspace / "inbox.sqlite"
    initialize(database)
    client.request("PUT", topic, {})
    try:
        client.request("PUT", subscription, {"topic": topic, "ackDeadlineSeconds": 10})
        events = build_scenario("duplicate", REFERENCE)
        published = client.request(
            "POST",
            topic + ":publish",
            {
                "messages": [
                    {"data": base64.b64encode(json.dumps(event).encode()).decode()}
                    for event in events
                ]
            },
        )
        received = 0
        started = time.monotonic()
        while received < len(events):
            if time.monotonic() - started > 30:
                raise TimeoutError("Emulator delivery deadline")
            batch = client.request(
                "POST", subscription + ":pull", {"maxMessages": 100, "returnImmediately": True}
            )
            for item in batch.get("receivedMessages", []):
                raw = json.loads(base64.b64decode(item["message"]["data"]))
                # Commit the local durable inbox before acknowledging the transport.
                await asyncio.to_thread(publish, database, raw, time.time())
                client.request("POST", subscription + ":acknowledge", {"ackIds": [item["ackId"]]})
                received += 1
            if not batch.get("receivedMessages"):
                await asyncio.sleep(0.05)
        await drain(database, DEMO_SETTINGS)
        result = {
            "transport": "official-pubsub-emulator",
            "cloud_deployed": False,
            "published": len(published["messageIds"]),
            "local_processing": report(database),
        }
        assert result["published"] == 6 and result["local_processing"]["processed_unique"] == 5
        (workspace / "emulator-evidence.json").write_text(
            json.dumps(result, indent=2) + "\n", encoding="utf-8"
        )
        return result
    finally:
        client.request("DELETE", subscription)
        client.request("DELETE", topic)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Official local Pub/Sub emulator smoke")
    parser.add_argument("--endpoint", default="http://127.0.0.1:18085")
    parser.add_argument("--workspace", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(asyncio.run(smoke(args.endpoint, args.workspace)), indent=2))
