#!/usr/bin/env python3
"""The sidecar against a nats-server cluster and a TLS server, end to end.

cluster failover
    A 3-node cluster; the sidecar is given node 1 only (--server). JetStream runs on nodes 2 and
    3 only, so the sidecar's buckets and streams cannot live on node 1, which is then killed:
    the sidecar has to reconnect to a node learnt from the server's connect_urls, and serve
    subscribe requests and match data again from there.

TLS
    A TLS-only server and --tls-ca: the sidecar connects and serves requests, reconnects with a
    fresh TLS session after the server restarts (no handshake errors on the new server), and
    refuses a server certificate issued for another host, logging why.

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
            if i > 0:  # JetStream on nodes 2 and 3 only: nothing of the sidecar's on node 1
                command += ["-js", "-sd", temp / f"cluster-js{i + 1}"]
            nodes.append(start(command, log))
        for i, node in enumerate(nodes):
            wait_for_log(node, temp / f"cluster-node{i + 1}.log", "Server is ready")

        # Node 3 answers JetStream API requests once the meta group (nodes 2 and 3) has a leader.
        # A fresh connection per probe: a socket file that timed out once can't be read again.
        def jetstream_ready() -> bool:
            probe = NatsClient("127.0.0.1", client_ports[2])
            try:
                return "error" not in probe.request("$JS.API.INFO", {}, timeout=2)
            except TimeoutError:
                return False
            finally:
                probe.close()

        wait_until(jetstream_ready, 30, "JetStream on nodes 2 and 3")
        client = NatsClient("127.0.0.1", client_ports[2])

        sidecar = start(
            sidecar_command(args, "sidecar-it-cluster", "--server", f"127.0.0.1:{client_ports[0]}"),
            sidecar_log,
        )
        wait_for_log(sidecar, sidecar_log, "Sidecar engine started")
        if f"Connected to NATS at 127.0.0.1:{client_ports[0]}" not in sidecar_log.read_text():
            raise AssertionError("sidecar did not connect to node 1")

        assert_matches_flow(client_ports[2], subscribe(client, "cluster-client-1"))

        kill(nodes[0])
        wait_until(lambda: count_in_log(sidecar_log, "Connected to NATS at") >= 2, 20,
                   "the sidecar to fail over")
        if sidecar.poll() is not None:
            raise AssertionError(f"sidecar exited with status {sidecar.returncode}")

        # Served from the new node: the request subscription was restored, and data published
        # on node 3 still reaches the matcher and comes out again.
        client.close()
        client = NatsClient("127.0.0.1", client_ports[2])
        deadline = time.monotonic() + 10
        while True:
            try:
                second = subscribe(client, "cluster-client-2")
                break
            except TimeoutError:
                if time.monotonic() > deadline:
                    raise
        assert_matches_flow(client_ports[2], second)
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
        except Exception:
            for path in logs:
                if path.exists():
                    print(f"\n--- {path.name} ---\n{path.read_text(errors='replace')}")
            raise
    print("sidecar topology integration tests passed")


if __name__ == "__main__":
    main()
