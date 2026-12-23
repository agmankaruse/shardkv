#!/usr/bin/env python3
"""Exercise actual TCP Raft, disk recovery and atomic visibility across processes."""

import concurrent.futures
import http.client
import json
import os
import random
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def ports():
    for _ in range(100):
        base = random.randrange(12000, 30000)
        ports = [base + 10 * i for i in range(3)]
        listeners = []
        try:
            for port in ports:
                for offset in range(4):
                    sock = socket.socket()
                    listeners.append(sock)
                    sock.bind(("127.0.0.1", port + offset))
            return dict(zip("abc", ports))
        except OSError:
            continue
        finally:
            for sock in listeners:
                sock.close()
    raise RuntimeError("no free port ranges")


class Cluster:
    def __init__(self, binary, directory):
        self.binary = binary
        self.dir = Path(directory)
        self.nodes = {}
        self.ports = ports()

    def start(self, name):
        peers = ",".join(f"{key}=127.0.0.1:{p}" for key, p in self.ports.items())
        with (self.dir / f"{name}.log").open("ab") as log:
            self.nodes[name] = subprocess.Popen(
                [self.binary, "-node", name, "-peers", peers, "-data", self.dir / name],
                stdout=log,
                stderr=log,
            )

    def kill(self, name):
        proc = self.nodes.pop(name)
        proc.kill()
        proc.wait(timeout=5)

    def close(self):
        for name in list(self.nodes):
            self.kill(name)

    def request(self, node, path, body=None, expected=200, timeout=12):
        end = time.monotonic() + timeout
        reason = None
        while time.monotonic() < end:
            if self.nodes[node].poll() is not None:
                raise RuntimeError((self.dir / f"{node}.log").read_text())
            conn = http.client.HTTPConnection("127.0.0.1", self.ports[node], timeout=2)
            try:
                conn.request(
                    "GET" if body is None else "POST",
                    path,
                    body=None if body is None else json.dumps(body),
                    headers={"Content-Type": "application/json"},
                )
                response = conn.getresponse()
                data = response.read()
                if response.status == expected:
                    return json.loads(data)
                if response.status != 503:
                    raise AssertionError((node, path, response.status, data))
                reason = data
            except (OSError, http.client.HTTPException) as exc:
                reason = exc
            finally:
                conn.close()
            time.sleep(0.05)
        raise TimeoutError((node, path, reason))


def write(i):
    # FNV-1a maps these two keys to different shards for a two-shard cluster.
    return {"id": f"txn-{i}", "writes": [{"key": k, "value": str(i)} for k in "ab"]}


def check(view, expected=None):
    a, b = (view["records"][k] for k in "ab")
    assert a == b and a["value"] is not None, view
    if expected is not None:
        assert a["value"] == str(expected), view


def run(c):
    read = "/v1/read?key=a&key=b"
    for name in "abc":
        c.start(name)
    first = c.request("b", "/v1/txn", write(0))
    check(c.request("c", read), 0)
    leaders = c.request("a", "/v1/status")["leaders"]
    print("Initial leaders (journal, shards 1 and 2):", leaders)
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda n: c.request(n, "/v1/txn", write(0)), "abc" * 8))
        assert all(r == first for r in results)
        writes = [
            pool.submit(c.request, "abc"[i % 3], "/v1/txn", write(i))
            for i in range(1, 21)
        ]
        samples = 0
        while not all(w.done() for w in writes):
            check(c.request("b", read))
            samples += 1
            time.sleep(0.005)
        assert sorted(w.result()["revision"] for w in writes) == list(range(2, 22))
    print("Concurrent read snapshots checked:", samples)
    # Reject one conditional write and check the other shard was rolled back.
    before = c.request("a", read)
    bad = write(500)
    bad["writes"][1]["if_revision"] = 0
    assert c.request("b", "/v1/txn", bad, 409)["status"] == "aborted"
    assert c.request("c", read) == before
    for group in range(3):
        end = time.monotonic() + 8
        while True:
            victim = c.request("a", "/v1/status")["leaders"][group]
            if victim:
                break
            assert time.monotonic() < end, "leader discovery timed out"
            time.sleep(0.1)
        c.kill(victim)
        survivor = next(iter(c.nodes))
        value = group + 50
        c.request(survivor, "/v1/txn", write(value))
        check(c.request(survivor, read), value)
        check(c.request(survivor, read + "&at=1"), 0)
        elected = c.request(survivor, "/v1/status")["leaders"][group]
        assert elected and elected != victim, (victim, elected)
        print(f"Group {group}: killed {victim}, elected {elected}")
        c.start(victim)
        # Confirm this replica has applied the journal before the next kill.
        end = time.monotonic() + 8
        while c.request(victim, "/v1/status")["local_revision"] < 23 + group:
            assert time.monotonic() < end, "replica did not catch up"
            time.sleep(0.1)
    # Leave the journal leader alone. It must not acknowledge a new write
    # or return a "current" snapshot without a voting majority.
    leader = c.request("a", "/v1/status")["leaders"][0]
    assert leader in c.nodes
    for node in list(c.nodes):
        if node != leader:
            c.kill(node)
    c.request(leader, "/v1/txn", write(99), expected=503, timeout=6)
    c.request(leader, read, expected=503, timeout=6)
    print("Minority refused both the write and the latest read")
    c.close()
    for name in "abc":
        c.start(name)
    # The interrupted proposal may be replayed after recovery. Its receipt
    # and the write set must be stable across retries.
    retry = c.request("a", "/v1/txn", write(99))
    assert retry["revision"] == 26, retry
    assert c.request("b", "/v1/txn", write(99)) == retry
    check(c.request("a", read), 99)
    check(c.request("a", read + "&at=25"), 52)
    assert c.request("c", "/v1/txn", write(0)) == first
    check(c.request("b", read + "&at=1"), 0)
    print(
        "PASS: failover, rollback, atomic reads, retries, full restart and MVCC history"
    )


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=os.getcwd()) as d:
        cluster = Cluster(sys.argv[1], d)
        try:
            run(cluster)
        except Exception:
            for log in Path(d).glob("*.log"):
                print(log.name, log.read_text()[-2000:], file=sys.stderr)
            raise
        finally:
            cluster.close()
