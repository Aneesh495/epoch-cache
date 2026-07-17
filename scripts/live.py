"""Exercise a real loopback client against a fresh epoch-cache process."""
from pathlib import Path
import argparse
import hashlib
import http.client
import json
import socket
import subprocess
import tempfile
import time

ALPHA = "/api/cache/alpha"
BETA = "/api/cache/beta"
AOPS = "/api/ops/alpha"
BOPS = "/api/ops/beta"
ADMIN = "demo-admin-credential-2025"
TOKENS = {"alpha": "demo-alpha-credential-2025", "beta": "demo-beta-credential-2025"}


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Client:
    def __init__(self, port):
        self.port = port

    def call(self, method, path, body=None, want=(200,), token=ADMIN):
        with http_connection(self.port) as http:
            headers = {"Accept": "application/json"}
            if token:
                headers["Authorization"] = "Bearer " + token
            if body is not None:
                headers["Content-Type"] = "application/json"
            http.request(method, path, body=None if body is None else json.dumps(body), headers=headers)
            response = http.getresponse()
            content = response.read(2_000_000)
            if response.status not in want:
                raise AssertionError((method, path, response.status, content[:1000]))
            return json.loads(content) if response.getheader("Content-Type", "").startswith("application/json") else content

    def get(self, path, want=(200,)):
        return self.call("GET", path, want=want)

    def poll(self, path, condition, timeout=4):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            result = self.get(path)
            if condition(result):
                return result
            time.sleep(0.01)
        raise AssertionError(f"condition timed out for {path}: {result}")

    def origin(self, tenant, key, delay=0, available=True, fresh=200, cost=700):
        return self.call("PUT", f"/api/origin/{tenant}/{key}", {
            "version": {"epoch": 1, "revision": 1}, "body": f"body-{key}", "cost": cost,
            "freshness": {"fresh": fresh, "revalidate": 1200, "on_error": 1500},
            "delay_ms": delay, "available": available,
        })


class http_connection:
    def __init__(self, port):
        self.connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)

    def __enter__(self):
        return self.connection

    def __exit__(self, *_):
        self.connection.close()


def ready(client, process):
    end = time.monotonic() + 10
    while time.monotonic() < end:
        if process.poll() is not None:
            raise RuntimeError(f"service exited {process.returncode}")
        try:
            return client.get("/health")
        except (OSError, http.client.HTTPException):
            time.sleep(0.025)
    raise TimeoutError("cache API startup")


def verify(demo):
    """Check the operation outcomes and exact counters from HTTP receipts."""
    require = lambda condition, message: check(condition, message)
    race = demo["race"]
    start = race["stale"]["generation"]
    require(race["fresh"]["class"] == "fresh" and race["fresh"]["version"] == {"epoch": 1, "revision": 1}, "seed fill")
    require(race["stale"]["class"] == "revalidating" and race["stale"]["body_utf8"] == "body-hero", "SWR response")
    require(race["purge"]["retired_leases"] == 1 and race["purge"]["disk_removed"] == 1, "hard purge removed disk and lease")
    require(race["cold"]["class"] == "loading" and race["cold"]["body_utf8"] is None, "cold read after purge")
    require(race["after"]["class"] == "backoff" and race["after"]["body_utf8"] is None, "outage after hard purge")
    events = race["stats"]["audit"]
    old = [(index, e) for index, e in enumerate(events) if e["generation"] == start]
    require([e["kind"] for _, e in old] == ["start", "fenced"], "retired generation published")
    purge = next((index, e) for index, e in enumerate(events) if e["generation"] == race["purge"]["generation"])
    require(old[0][0] < purge[0] < old[1][0] and old[0][1]["at"] <= purge[1]["at"] <= old[1][1]["at"], "purge order")
    for field, amount in (("origin_calls", 2), ("origin_finished", 2), ("origin_cost", 1400)):
        require(race["stats"]["work"][field] - race["before"]["work"][field] == amount, f"race {field}")
    require(race["stats"]["cache"]["fenced"] - race["before"]["cache"]["fenced"] == 1, "race fence counter")
    require(demo["outage_stale"]["class"] == "outage_stale", "outage stale separate from purge")

    deadline = demo.get("deadline")
    if deadline is not None:
        pending, after = deadline["pending"], deadline["after"]
        before = deadline["before"]
        require(pending["class"] == "revalidating" and pending["generation"] is not None, "deadline refresh started")
        require(deadline["stale"]["class"] == "outage_stale" and deadline["stale"]["body_utf8"] == "body-deadline", "timeout stale response")
        require(deadline["strict"]["class"] == "backoff" and deadline["strict"]["body_utf8"] is None, "timeout strict response")
        require(after["work"]["origin_deadline"] - before["work"]["origin_deadline"] == 1, "physical timeout counter")
        require(after["work"]["origin_calls"] - before["work"]["origin_calls"] == 1, "timeout origin amplification")
        require(after["cache"]["origin_timeouts"] - before["cache"]["origin_timeouts"] == 1, "cache timeout counter")
        events = [event["kind"] for event in after["audit"] if event["generation"] == pending["generation"]]
        require(events == ["start", "origin_timeout"], "origin timeout audit")

    storm = demo["storm"]
    before, after = storm["before"]["work"], storm["after"]["work"]
    require(storm["dedup"]["class"] == "joined", "duplicate request coalesced")
    require(len(storm["submitted"]) == 4 and all(item["class"] == "loading" for item in storm["submitted"]), "queue receipts")
    require(len({item["generation"] for item in storm["submitted"]}) == 4, "distinct accepted leases")
    require(storm["mass_purge"]["retired_leases"] == 4, "mass purge retired active and queued leases")
    require(storm["rejected"]["class"] == "queue_full", "physical queue rejected request during retired work")
    require(storm["beta_value"]["class"] == "fresh" and storm["beta_value"]["body_utf8"] == "body-canary", "beta progressed during alpha outage")
    require(storm["alpha_during_beta"]["work"]["active"] == 1, "beta request overlapped alpha origin work")
    for field, amount in (("origin_calls", 1), ("queued_deadline", 3), ("origin_deadline", 1), ("scheduled", 4), ("rejected", 1)):
        require(after[field] - before[field] == amount, f"storm {field}")
    require(after["active"] == after["in_system"] == 0, "worker permits leaked")
    require(after["peak_active"] <= storm["after"]["workers"] == 1, "worker limit")
    require(after["peak_system"] == storm["after"]["queue_limit"] == 4, "queue peak")
    require(demo["restart"]["class"] == "loading" and demo["restart"]["body_utf8"] is None, "purge durable across restart")
    require(demo["auth"] == {"alpha_own_cache": "loading", "beta_to_alpha": "unauthorized", "tenant_operator": "unauthorized"}, "tenant auth boundary")
    summary = {"fenced_generations": 1, "alpha_origin_calls_during_storm": 1, "queued_deadlines": 3, "beta_progress": True}
    if deadline is not None:
        summary["origin_timeout_stale"] = True
    return summary


def check(condition, label):
    if not condition:
        raise ValueError(label)


def demo(binary, viewer=None):
    with tempfile.TemporaryDirectory(prefix="epoch-live-") as temp:
        directory = Path(temp)
        config = json.loads(subprocess.check_output([binary, "config"]))
        config["retry_ms"] = 800
        config["lease_ms"] = 900
        config["audit_capacity"] = 256
        for name in ("alpha", "beta"):
            config["tenants"][name].update(disk_bytes=65536, workers=1, queue_limit=4)
        config_path = directory / "config.json"
        config_path.write_text(json.dumps(config), encoding="utf-8")
        credentials = directory / "credentials.json"
        credentials.write_text(json.dumps({"admin": ADMIN, "tenants": TOKENS}), encoding="utf-8")
        credentials.chmod(0o600)
        port = free_port()
        client = Client(port)
        args = [binary, "serve", "--bind", f"127.0.0.1:{port}", "--config", config_path,
                "--disk", directory / "disk.db", "--credentials", credentials]
        if viewer:
            args += ["--viewer", viewer]
        with (directory / "service.log").open("w+b") as log:
            def launch():
                process = subprocess.Popen(args, stdout=log, stderr=log)
                try:
                    ready(client, process)
                except BaseException:
                    stop(process)
                    log.seek(0)
                    print(log.read().decode(errors="replace"))
                    raise
                return process

            def stop(process):
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()

            server = launch()
            try:
                viewer_assets = {}
                if viewer:
                    for name in ("/", "/app.js", "/style.css"):
                        viewer_assets[name] = hashlib.sha256(client.get(name)).hexdigest()
                auth = {
                    "beta_to_alpha": client.call("GET", ALPHA+"/one", want=(401,), token=TOKENS["beta"])["error"],
                    "tenant_operator": client.call("GET", AOPS, want=(401,), token=TOKENS["alpha"])["error"],
                    "alpha_own_cache": client.call("GET", ALPHA+"/auth", want=(202,), token=TOKENS["alpha"])["class"],
                }
                client.poll(AOPS, lambda row: row["work"]["in_system"] == 0)
                client.origin("alpha", "hero", fresh=500)
                client.get(ALPHA+"/hero", want=(202,))
                client.poll(AOPS, lambda row: row["work"]["in_system"] == 0)
                fresh = client.get(ALPHA+"/hero")
                client.origin("alpha", "hero", delay=330, fresh=500)
                before = client.get(AOPS)
                while client.get(AOPS)["at"] < fresh["validated_at"] + 510:
                    time.sleep(0.01)
                stale = client.get(ALPHA+"/hero?stale=true")
                client.poll(AOPS, lambda row: row["work"]["origin_calls"] == before["work"]["origin_calls"] + 1)
                purge = client.call("DELETE", ALPHA+"/hero")
                client.origin("alpha", "hero", available=False, fresh=500)
                cold = client.get(ALPHA+"/hero?stale=true", want=(202,))
                stats = client.poll(AOPS, lambda row: row["work"]["in_system"] == 0)
                after = client.get(ALPHA+"/hero?stale=true", want=(503,))
                race = dict(fresh=fresh, stale=stale, before=before, purge=purge, cold=cold, stats=stats, after=after)

                client.origin("alpha", "stale", fresh=200)
                client.get(ALPHA+"/stale", want=(202,))
                client.poll(AOPS, lambda row: row["work"]["in_system"] == 0)
                client.origin("alpha", "stale", available=False, fresh=200)
                time.sleep(0.23)
                check(client.get(ALPHA+"/stale?stale=true")["class"] == "revalidating", "separate SWR setup")
                client.poll(AOPS, lambda row: row["work"]["in_system"] == 0)
                outage_stale = client.get(ALPHA+"/stale?stale=true")

                config["lease_ms"] = 330
                client.call("PUT", "/api/config", config)
                client.origin("alpha", "deadline", fresh=270)
                client.get(ALPHA+"/deadline", want=(202,))
                client.poll(AOPS, lambda row: row["work"]["in_system"] == 0)
                seed = client.get(ALPHA+"/deadline")
                client.origin("alpha", "deadline", delay=2300, fresh=270)
                before_deadline = client.get(AOPS)
                client.poll(AOPS, lambda row: row["at"] >= seed["validated_at"] + 280)
                pending = client.get(ALPHA+"/deadline?stale=true")
                after_deadline = client.poll(AOPS, lambda row: row["work"]["in_system"] == 0)
                deadline = {
                    "before": before_deadline, "pending": pending, "after": after_deadline,
                    "strict": client.get(ALPHA+"/deadline", want=(503,)),
                    "stale": client.get(ALPHA+"/deadline?stale=true"),
                }
                config["lease_ms"] = 900
                client.call("PUT", "/api/config", config)

                for key in range(5):
                    client.origin("alpha", f"slow-{key}", delay=2100, available=False)
                client.origin("beta", "canary", fresh=2500, cost=9)
                before = client.get(AOPS)
                submitted = [client.get(ALPHA+"/slow-0", want=(202,))]
                client.poll(AOPS, lambda row: row["work"]["active"] == 1)
                config["lease_ms"] = 330
                client.call("PUT", "/api/config", config)
                submitted.extend(client.get(ALPHA+f"/slow-{key}", want=(202,)) for key in range(1, 4))
                dedup = client.get(ALPHA+"/slow-0", want=(202,))
                mass = client.call("DELETE", ALPHA)
                rejected = client.get(ALPHA+"/slow-4", want=(429,))
                client.get(BETA+"/canary", want=(202,))
                client.poll(BOPS, lambda row: row["work"]["completed"] == 1)
                beta_value = client.get(BETA+"/canary")
                alpha_during_beta = client.get(AOPS)
                after = client.poll(AOPS, lambda row: row["work"]["in_system"] == 0)
                storm = dict(before=before, after=after, dedup=dedup, submitted=submitted, mass_purge=mass,
                             rejected=rejected, beta_value=beta_value, alpha_during_beta=alpha_during_beta)
                client.call("POST", AOPS+"/reconcile")
            finally:
                stop(server)

            server = launch()
            try:
                restart = client.get(ALPHA+"/hero", want=(202,))
                check(client.get(BETA+"/canary")["tier"] == "disk", "disk read after restart")
            finally:
                stop(server)

    evidence = dict(schema=1, auth=auth, race=race, outage_stale=outage_stale, storm=storm, restart=restart, viewer_assets=viewer_assets, deadline=deadline)
    evidence["verification"] = verify(evidence)
    return evidence


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--viewer", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    result = demo(args.binary.resolve(), args.viewer)
    args.out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result["verification"], sort_keys=True))
