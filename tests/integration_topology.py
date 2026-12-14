#!/usr/bin/env python3
"""The sidecar against a nats-server cluster and a TLS server, end to end.

cluster failover
    A 3-node JetStream cluster; the sidecar is given node 1 only (--server) and creates its
    buckets with --jetstream-replicas 3, so every node holds a copy of its state. Node 1 is
    killed: the sidecar has to reconnect to a node learnt from the server's connect_urls, keep
    the leases it had (unsubscribing an earlier subscription still works), and serve subscribe
    requests and match data again.

TLS
    A TLS-only server and --tls-ca: the sidecar connects and serves requests, reconnects with a
    fresh TLS session after the server restarts (no handshake errors on the new server), and
    refuses a server certificate issued for another host, logging why.

health endpoint
    --health-port with a 1 s grace period, the sidecar started before its server: /healthz
    answers without NATS (200, then 503 once the grace period is over), turns 200 once
    connected, 503 again after the server is killed and 200 after it is back; /stats serves the
    stats JSON with the connection state, /metrics the same in the Prometheus text format.

usage: integration_topology.py --nats-server BIN --sidecar BIN --config CONFIG
Certificates are generated with the openssl CLI.
"""

import argparse
import json
import ssl
import struct
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

from integration_sidecar import NatsClient, free_port, stop_process, wait_for_log


def start(command: list, log_path: Path) -> subprocess.Popen:
    with log_path.open("a") as output:
        return subprocess.Popen(
            [str(part) for part in command], stdout=output, stderr=subprocess.STDOUT
        )


def kill(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.kill()
    process.wait(timeout=10)


def count_in_log(log_path: Path, text: str) -> int:
    return log_path.read_text(errors="replace").count(text) if log_path.exists() else 0


def wait_until(predicate, timeout: float, what: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.1)
    raise TimeoutError(f"timed out waiting for {what}")


def sidecar_command(args, bucket: str, *connection: str) -> list:
    return [
        args.sidecar, "-c", args.config, *connection,
        "--lease-bucket", bucket, "--lease-ttl", "30", "--lease-check-interval", "1",
        "--workers", "2", "--stats-interval", "60",
    ]


def msgpack_temperature(value: float) -> bytes:
    """{"temperature": value} in msgpack (fixmap of 1, fixstr key, float64)."""
    key = b"temperature"
    return bytes([0x81, 0xA0 | len(key)]) + key + b"\xcb" + struct.pack(">d", value)


def subscribe(client: NatsClient, client_id: str) -> int:
    reply = client.request(
        "sidecar.subscribe", {"expression": "temperature > 30.0", "client_id": client_id}
    )
    if not isinstance(reply.get("id"), int) or "error" in reply:
        raise AssertionError(f"unexpected subscribe reply: {reply}")
    return reply["id"]


def assert_matches_flow(port: int, subscription_id: int, tls: "ssl.SSLContext | None" = None):
    """A matching message published on the node at `port` comes out on the subscription's subject.

    Publishes repeatedly from its own connection (interest may still be reaching other cluster
    nodes) while another connection waits for the output - one blocking read, since a socket
    file that timed out once can't be read again."""
    output_subject = f"sensor.filtered.{subscription_id}"
    reader = NatsClient("127.0.0.1", port, tls_context=tls)
    publisher = NatsClient("127.0.0.1", port, tls_context=tls)
    stop = threading.Event()

    def publish() -> None:
        while not stop.is_set():
            publisher.publish("sensor.data", msgpack_temperature(35.0))
            stop.wait(0.2)

    thread = threading.Thread(target=publish, daemon=True)
    try:
        reader.subscribe_raw(output_subject)
        thread.start()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            event = reader.read_message(timeout=max(0.1, deadline - time.monotonic()))
            if event is not None and event[0] == output_subject:
                return
        raise AssertionError(f"no output on {output_subject}")
    finally:
        stop.set()
        if thread.is_alive():
            thread.join(timeout=5)
        reader.close()
        publisher.close()


def attempt(port: int, action):
    """`action` on a fresh connection to `port`; None if it times out or the reply is an error.
    Fresh each time: a socket file that timed out once can't be read again."""
    client = NatsClient("127.0.0.1", port)
    try:
        result = action(client)
    except (TimeoutError, AssertionError):
        return None
    finally:
        client.close()
    if isinstance(result, dict) and "error" in result:
        return None
    return result


def retry(produce, timeout: float, what: str):
    """produce() until it returns something other than None."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = produce()
        if result is not None:
            return result
        time.sleep(0.2)
    raise TimeoutError(f"timed out waiting for {what}")


def generate_certificate(directory: Path, name: str, host_san: str) -> tuple:
    cert, key = directory / f"{name}.pem", directory / f"{name}.key"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
         "-nodes", "-days", "2", "-subj", f"/CN={name}", "-addext",
         f"subjectAltName={host_san}", "-keyout", str(key), "-out", str(cert)],
        check=True, capture_output=True,
    )
    return cert, key


def tls_context(ca: Path) -> ssl.SSLContext:
    return ssl.create_default_context(cafile=str(ca))


def test_cluster_failover(args, temp: Path, logs: list) -> None:
    client_ports = [free_port() for _ in range(3)]
    route_ports = [free_port() for _ in range(3)]
    routes = ",".join(f"nats-route://127.0.0.1:{port}" for port in route_ports)
    nodes = []
    client = None
    sidecar = None
    sidecar_log = temp / "cluster-sidecar.log"
    logs.append(sidecar_log)
    try:
        for i in range(3):
            log = temp / f"cluster-node{i + 1}.log"
            logs.append(log)
            command = [
                args.nats_server, "-a", "127.0.0.1", "-p", client_ports[i],
                "--cluster", f"nats://127.0.0.1:{route_ports[i]}", "--cluster_name", "sidecar-it",
                "--routes", routes, "-n", f"node{i + 1}",
            ]
            command += ["-js", "-sd", temp / f"cluster-js{i + 1}"]
            nodes.append(start(command, log))
        for i, node in enumerate(nodes):
            wait_for_log(node, temp / f"cluster-node{i + 1}.log", "Server is ready")

        # Node 3 answers JetStream API requests once the meta group has a leader.
        wait_until(
            lambda: attempt(client_ports[2], lambda c: c.request("$JS.API.INFO", {}, timeout=2)),
            30, "JetStream meta leader")

        sidecar = start(
            sidecar_command(args, "sidecar-it-cluster", "--server", f"127.0.0.1:{client_ports[0]}",
                            "--jetstream-replicas", "3"),
            sidecar_log,
        )
        wait_for_log(sidecar, sidecar_log, "Sidecar engine started")
        if f"Connected to NATS at 127.0.0.1:{client_ports[0]}" not in sidecar_log.read_text():
            raise AssertionError("sidecar did not connect to node 1")

        client = NatsClient("127.0.0.1", client_ports[2])
        lease_info = client.request("$JS.API.STREAM.INFO.KV_sidecar-it-cluster", {})
        replicas = lease_info.get("config", {}).get("num_replicas")
        if replicas != 3:
            raise AssertionError(f"lease bucket created with {replicas} replica(s), not 3")
        first = subscribe(client, "cluster-client-1")
        assert_matches_flow(client_ports[2], first)
        client.close()
        client = None

        kill(nodes[0])
        wait_until(lambda: count_in_log(sidecar_log, "Connected to NATS at") >= 2, 20,
                   "the sidecar to fail over")
        if sidecar.poll() is not None:
            raise AssertionError(f"sidecar exited with status {sidecar.returncode}")

        # Served from the new node, with the state node 1 held a copy of: the lease made before
        # the failover can be released, and a new subscription is matched. Retried while
        # JetStream elects new leaders for the streams node 1 led.
        released = retry(lambda: attempt(client_ports[2], lambda c: c.request(
            "sidecar.unsubscribe", {"id": first, "client_id": "cluster-client-1"}, timeout=3)),
            30, "unsubscribe after the failover")
        if released != {"id": first, "removed": True}:
            raise AssertionError(f"lease from before the failover not released: {released}")
        second = retry(lambda: attempt(client_ports[2],
                                       lambda c: subscribe(c, "cluster-client-2")),
                       30, "subscribe after the failover")
        assert_matches_flow(client_ports[2], second)

        # The stats report the failover: connected, to another node, one reconnect, and the
        # disconnect from node 1 counted.
        stats = retry(lambda: attempt(client_ports[2],
                                      lambda c: c.request("sidecar.stats", {}, timeout=3)),
                      10, "stats after the failover")
        link = stats.get("nats")
        if not link:
            raise AssertionError(f"stats carry no NATS connection state: {stats}")
        old_server = f"127.0.0.1:{client_ports[0]}"
        if (not link["connected"] or link["server"] == old_server or link["reconnects"] != 1
                or link["disconnects"] != 1):
            raise AssertionError(f"stats don't show the failover from {old_server}: {link}")
        print("cluster failover: ok")
    finally:
        if client is not None:
            client.close()
        if sidecar is not None:
            stop_process(sidecar, "cluster sidecar")
        for node in nodes:
            kill(node)


def test_tls_reconnect(args, temp: Path, logs: list) -> None:
    cert, key = generate_certificate(temp, "localhost", "DNS:localhost,IP:127.0.0.1")
    port = free_port()
    server_command = [
        args.nats_server, "-a", "127.0.0.1", "-p", port, "-js", "-sd", temp / "tls-js",
        "--tls", "--tlscert", cert, "--tlskey", key,
    ]
    first_log, second_log, sidecar_log = (
        temp / "tls-server-1.log", temp / "tls-server-2.log", temp / "tls-sidecar.log")
    logs.extend([first_log, second_log, sidecar_log])
    server = sidecar = client = None
    try:
        server = start(server_command, first_log)
        wait_for_log(server, first_log, "Server is ready")
        sidecar = start(
            sidecar_command(args, "sidecar-it-tls", "-a", "127.0.0.1", "-p", str(port),
                            "--tls-ca", str(cert)),
            sidecar_log,
        )
        wait_for_log(sidecar, sidecar_log, "Sidecar engine started")
        client = NatsClient("127.0.0.1", port, tls_context=tls_context(cert))
        assert_matches_flow(port, subscribe(client, "tls-client-1"), tls_context(cert))
        client.close()
        client = None

        kill(server)
        server = start(server_command, second_log)
        wait_for_log(server, second_log, "Server is ready")
        wait_until(lambda: count_in_log(sidecar_log, "Connected to NATS at") >= 2, 20,
                   "the sidecar to reconnect over TLS")

        client = NatsClient("127.0.0.1", port, tls_context=tls_context(cert))
        assert_matches_flow(port, subscribe(client, "tls-client-2"), tls_context(cert))
        if "TLS handshake error" in second_log.read_text(errors="replace"):
            raise AssertionError("TLS handshake errors on the restarted server")
        print("TLS reconnect: ok")
    finally:
        if client is not None:
            client.close()
        if sidecar is not None:
            stop_process(sidecar, "TLS sidecar")
        if server is not None:
            kill(server)


def test_tls_wrong_host(args, temp: Path, logs: list) -> None:
    cert, key = generate_certificate(temp, "wrong.example", "DNS:wrong.example")
    port = free_port()
    server_log, sidecar_log = temp / "wrong-host-server.log", temp / "wrong-host-sidecar.log"
    logs.extend([server_log, sidecar_log])
    server = sidecar = None
    try:
        server = start(
            [args.nats_server, "-a", "127.0.0.1", "-p", port, "--tls", "--tlscert", cert,
             "--tlskey", key],
            server_log,
        )
        wait_for_log(server, server_log, "Server is ready")
        sidecar = start(
            sidecar_command(args, "sidecar-it-wrong-host", "-a", "127.0.0.1", "-p", str(port),
                            "--tls-ca", str(cert)),
            sidecar_log,
        )
        wait_for_log(sidecar, sidecar_log, "certificate verify failed")
        if "Connected to NATS" in sidecar_log.read_text(errors="replace"):
            raise AssertionError("sidecar connected to a server presenting another host's cert")
        print("TLS wrong host refused: ok")
    finally:
        if sidecar is not None:
            kill(sidecar)
        if server is not None:
            kill(server)


def http_get(port: int, path: str) -> tuple:
    """(status, parsed JSON body) of GET http://127.0.0.1:port/path; (None, error) if unreachable."""
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=3) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())
    except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
        return None, str(e)


def wait_for_health(port: int, status: int, timeout: float, what: str) -> dict:
    last = [None]

    def check() -> bool:
        last[0] = http_get(port, "/healthz")
        return last[0][0] == status
    try:
        wait_until(check, timeout, what)
    except TimeoutError as e:
        raise AssertionError(f"{e}; last /healthz answer: {last[0]}") from None
    return last[0][1]


def test_health_endpoint(args, temp: Path, logs: list) -> None:
    nats_port, health_port = free_port(), free_port()
    server_command = [args.nats_server, "-a", "127.0.0.1", "-p", nats_port, "-js",
                      "-sd", temp / "health-js"]
    first_log, second_log, sidecar_log = (
        temp / "health-server-1.log", temp / "health-server-2.log", temp / "health-sidecar.log")
    logs.extend([first_log, second_log, sidecar_log])
    server = sidecar = None
    try:
        # No server yet: the endpoint answers anyway, healthy for the grace period, then not.
        sidecar = start(
            sidecar_command(args, "sidecar-it-health", "-a", "127.0.0.1", "-p", str(nats_port),
                            "--health-port", str(health_port), "--health-disconnect-grace", "1"),
            sidecar_log,
        )
        wait_for_log(sidecar, sidecar_log, "Health endpoint listening")
        status, body = http_get(health_port, "/healthz")
        if status != 200 or body["nats"]["connected"]:
            raise AssertionError(f"within the grace period, before NATS: {status} {body}")
        body = wait_for_health(health_port, 503, 5, "/healthz to report the missing server")
        if body["status"] != "unavailable" or body["nats"]["errors"] < 1:
            raise AssertionError(f"unexpected /healthz body without NATS: {body}")

        server = start(server_command, first_log)
        wait_for_log(server, first_log, "Server is ready")
        wait_for_log(sidecar, sidecar_log, "Sidecar engine started")
        body = wait_for_health(health_port, 200, 5, "/healthz after connecting")
        if body["nats"]["server"] != f"127.0.0.1:{nats_port}":
            raise AssertionError(f"unexpected /healthz body when connected: {body}")
        status, stats = http_get(health_port, "/stats")
        if status != 200 or "received" not in stats or not stats["nats"]["connected"]:
            raise AssertionError(f"unexpected /stats answer: {status} {stats}")
        with urllib.request.urlopen(f"http://127.0.0.1:{health_port}/metrics", timeout=3) as r:
            content_type = r.headers.get("Content-Type", "")
            metrics = r.read().decode()
        samples = dict(line.rsplit(" ", 1) for line in metrics.splitlines()
                       if line and not line.startswith("#"))
        if (not content_type.startswith("text/plain; version=0.0.4")
                or samples.get("nats_sidecar_nats_connected") != "1"
                or "nats_sidecar_messages_received_total" not in samples
                or samples.get(f'nats_sidecar_nats_server_info{{server="127.0.0.1:{nats_port}"}}')
                != "1"):
            raise AssertionError(f"unexpected /metrics answer ({content_type}):\n{metrics}")

        kill(server)
        server = None
        wait_for_health(health_port, 503, 10, "/healthz after the server is killed")

        server = start(server_command, second_log)
        wait_for_log(server, second_log, "Server is ready")
        body = wait_for_health(health_port, 200, 20, "/healthz after the server is back")
        if body["nats"]["reconnects"] != 1:
            raise AssertionError(f"unexpected /healthz body after reconnecting: {body}")
        print("health endpoint: ok")
    finally:
        if sidecar is not None:
            stop_process(sidecar, "health sidecar")
        if server is not None:
            kill(server)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--nats-server", required=True, type=Path)
    parser.add_argument("--sidecar", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="nats-sidecar-topology-") as temp:
        logs: list = []
        try:
            test_cluster_failover(args, Path(temp), logs)
            test_tls_reconnect(args, Path(temp), logs)
            test_tls_wrong_host(args, Path(temp), logs)
            test_health_endpoint(args, Path(temp), logs)
        except Exception:
            for path in logs:
                if path.exists():
                    print(f"\n--- {path.name} ---\n{path.read_text(errors='replace')}")
            raise
    print("sidecar topology integration tests passed")


if __name__ == "__main__":
    main()
