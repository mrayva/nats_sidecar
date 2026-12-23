#!/usr/bin/env python3

import argparse
import json
import signal
import socket
import ssl
import struct
import subprocess
import tempfile
import time
from pathlib import Path


class NatsClient:
    def __init__(
        self,
        host: str,
        port: int,
        socket_timeout: float = 5,
        tls_context: "ssl.SSLContext | None" = None,
    ) -> None:
        self._socket = socket.create_connection((host, port), timeout=5)
        self._socket.settimeout(socket_timeout)
        self._next_sid = 1
        self._next_inbox = 1

        if tls_context is None:
            self._stream = self._socket.makefile("rb")
            info = self._readline()
        else:
            # The server sends INFO in plaintext, then expects the TLS handshake. Read INFO a byte
            # at a time so no buffered reader swallows the start of the handshake.
            raw = b""
            while not raw.endswith(b"\r\n"):
                chunk = self._socket.recv(1)
                if not chunk:
                    raise ConnectionError("NATS connection closed before INFO")
                raw += chunk
            info = raw[:-2]
            self._socket = tls_context.wrap_socket(self._socket, server_hostname=host)
            self._stream = self._socket.makefile("rb")
        if not info.startswith(b"INFO "):
            raise RuntimeError(f"expected INFO, received {info!r}")
        self._send(b'CONNECT {"verbose":false,"pedantic":false}\r\nPING\r\n')
        self._wait_for_pong()

    def close(self) -> None:
        self._stream.close()
        self._socket.close()

    def subscribe_raw(self, subject: str) -> int:
        """Plain, standing SUB (no auto-UNSUB) - used by churn_load_test.py's output listener to
        keep receiving many messages on a matched output topic, unlike request()'s own one-shot
        reply subscription. Caller drains it with read_message() in a loop."""
        sid = self._next_sid
        self._next_sid += 1
        self._send(f"SUB {subject} {sid}\r\nPING\r\n".encode())
        self._wait_for_pong()
        return sid

    def read_message(self, timeout: "float | None" = None):
        """Public, non-raising wrapper around _read_event() for a standing subscribe_raw()
        subscription - returns (subject, payload_bytes) for a real message, or None on a
        protocol no-op (PING/PONG/etc., already handled inside _read_event()) OR a read timeout
        (this NatsClient's own socket_timeout - the caller's loop is expected to check its own
        stop condition and call again, not treat a timeout as an error). `timeout` replaces the
        socket timeout for this read and later ones (request() sets its own)."""
        if timeout is not None:
            self._socket.settimeout(timeout)
        try:
            return self._read_event()
        except (socket.timeout, TimeoutError):
            return None

    def publish(self, subject: str, payload: bytes) -> None:
        """Fire-and-forget publish - no SUB/UNSUB, no reply wait. Used by
        churn_load_test.py's data-plane load generator; kept here (not
        duplicated there) since it's a generically useful NatsClient
        primitive, same reasoning as request() itself living here."""
        self._send(f"PUB {subject} {len(payload)}\r\n".encode() + payload + b"\r\n")

    def request(self, subject: str, body: dict, timeout: float = 10) -> dict:
        sid = self._next_sid
        self._next_sid += 1
        inbox = f"_INBOX.sidecar.integration.{self._next_inbox}"
        self._next_inbox += 1
        payload = json.dumps(body, separators=(",", ":")).encode()

        self._send(
            f"SUB {inbox} {sid}\r\nUNSUB {sid} 1\r\nPING\r\n".encode()
        )
        self._wait_for_pong()
        self._send(
            f"PUB {subject} {inbox} {len(payload)}\r\n".encode()
            + payload
            + b"\r\n"
        )

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            remaining = max(0.1, deadline - time.monotonic())
            self._socket.settimeout(remaining)
            event = self._read_event()
            if event is None:
                continue
            reply_subject, reply_payload = event
            if reply_subject == inbox:
                return json.loads(reply_payload)
        raise TimeoutError(f"request to {subject!r} timed out")

    def _send(self, data: bytes) -> None:
        self._socket.sendall(data)

    def _readline(self) -> bytes:
        line = self._stream.readline()
        if not line:
            raise ConnectionError("NATS connection closed")
        if not line.endswith(b"\r\n"):
            raise RuntimeError(f"invalid NATS line: {line!r}")
        return line[:-2]

    def _wait_for_pong(self) -> None:
        while True:
            line = self._readline()
            if line == b"PONG":
                return
            if line == b"PING":
                self._send(b"PONG\r\n")
            elif line.startswith(b"-ERR"):
                raise RuntimeError(line.decode(errors="replace"))

    def _read_event(self):
        line = self._readline()
        if line == b"PING":
            self._send(b"PONG\r\n")
            return None
        if line == b"PONG" or line == b"+OK" or line.startswith(b"INFO "):
            return None
        if line.startswith(b"-ERR"):
            raise RuntimeError(line.decode(errors="replace"))
        if not line.startswith(b"MSG "):
            raise RuntimeError(f"unexpected NATS protocol line: {line!r}")

        fields = line.split()
        if len(fields) not in (4, 5):
            raise RuntimeError(f"invalid MSG line: {line!r}")
        size = int(fields[-1])
        payload = self._stream.read(size)
        if len(payload) != size or self._stream.read(2) != b"\r\n":
            raise RuntimeError("truncated NATS message")
        # Raw bytes, not decode()'d here - request()'s own JSON control-plane replies are always
        # UTF-8 text, but subscribe_raw()/read_message() (churn_load_test.py's output listener)
        # need this for binary msgpack data-plane payloads too. json.loads() already accepts
        # bytes/bytearray directly (auto-detects encoding), so this is a safe, non-breaking
        # widening for request()'s own existing call site, not just an addition for the new one.
        return fields[1].decode(), payload


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for_log(process: subprocess.Popen, log_path: Path, text: str) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"process exited with status {process.returncode}")
        if log_path.exists() and text in log_path.read_text(errors="replace"):
            return
        time.sleep(0.1)
    raise TimeoutError(f"timed out waiting for {text!r}")


def stop_process(process: subprocess.Popen, name: str) -> None:
    if process.poll() is not None:
        if process.returncode != 0:
            raise RuntimeError(f"{name} exited with status {process.returncode}")
        return
    process.send_signal(signal.SIGINT)
    try:
        returncode = process.wait(timeout=30)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)
        raise TimeoutError(f"{name} did not stop after SIGINT")
    if returncode != 0:
        raise RuntimeError(f"{name} exited with status {returncode}")


def check_refused_startup_exits_nonzero(nats_server: Path, sidecar_bin: Path, config: Path) -> None:
    """Without JetStream the sidecar refuses to start; it must say so in its exit status, or a
    supervisor that restarts on failure leaves it down."""
    port = free_port()
    with tempfile.TemporaryDirectory(prefix="nats-sidecar-refused-") as temp:
        server_log = Path(temp) / "nats-server.log"
        sidecar_log = Path(temp) / "sidecar.log"
        server = None
        sidecar = None
        try:
            with server_log.open("w") as output:
                server = subprocess.Popen([str(nats_server), "-a", "127.0.0.1", "-p", str(port)],
                                          stdout=output, stderr=subprocess.STDOUT)
            wait_for_log(server, server_log, "Server is ready")
            with sidecar_log.open("w") as output:
                sidecar = subprocess.Popen([str(sidecar_bin), "-c", str(config), "-p", str(port)],
                                           stdout=output, stderr=subprocess.STDOUT)
            returncode = sidecar.wait(timeout=30)
            log = sidecar_log.read_text(errors="replace")
            if returncode != 1 or "refusing unsafe startup" not in log:
                raise AssertionError(f"expected a refused startup with status 1, got {returncode}:\n{log}")
        finally:
            if sidecar is not None and sidecar.poll() is None:
                sidecar.kill()
                sidecar.wait()
            if server is not None:
                stop_process(server, "nats-server")


def check_bad_command_lines(sidecar_bin: Path, config: Path) -> None:
    """A bad flag or value must be reported with status 1, not abort the process."""
    for args, expected in (
        (["--no-such-flag"], "no-such-flag"),
        (["--port", "notanumber"], "notanumber"),
        (["-c", str(config), "--stats-interval", "0"], "stats_interval_seconds"),
    ):
        done = subprocess.run([str(sidecar_bin), *args], capture_output=True, text=True, timeout=30)
        if done.returncode != 1 or expected not in done.stdout + done.stderr:
            raise AssertionError(f"{args}: status {done.returncode}\n{done.stdout}{done.stderr}")


def check_shutdown_publishes_the_queue(nats_server: Path, sidecar_bin: Path) -> None:
    """SIGTERM with a deep input queue must still publish every match of every received message."""
    messages, rows = 300, 5000
    port = free_port()
    with tempfile.TemporaryDirectory(prefix="nats-sidecar-shutdown-") as temp:
        server_log = Path(temp) / "nats-server.log"
        sidecar_log = Path(temp) / "sidecar.log"
        config = Path(temp) / "config.yaml"
        # One worker and a small publish limit, so the queue outlives the signal and overruns it.
        config.write_text(
            "input_subjects: [in]\ninput_columnar: true\noutput_prefix: out\nformat: msgpack\n"
            "worker_threads: 1\npublish_max_inflight: 64\n"
            "attributes: [{name: v, type: integer}]\n"
        )
        server = None
        sidecar = None
        clients = []
        try:
            with server_log.open("w") as output:
                server = subprocess.Popen([str(nats_server), "-js", "-a", "127.0.0.1", "-p", str(port),
                                           "-sd", str(Path(temp) / "store")],
                                          stdout=output, stderr=subprocess.STDOUT)
            wait_for_log(server, server_log, "Server is ready")
            with sidecar_log.open("w") as output:
                sidecar = subprocess.Popen([str(sidecar_bin), "-c", str(config), "-p", str(port)],
                                           stdout=output, stderr=subprocess.STDOUT)
            wait_for_log(sidecar, sidecar_log, "Sidecar engine started")
            client = NatsClient("127.0.0.1", port)
            clients.append(client)
            listener = NatsClient("127.0.0.1", port)
            clients.append(listener)
            topic = client.request("sidecar.subscribe",
                                   {"expression": "v > 10", "client_id": "shutdown"})["topic"]
            listener.subscribe_raw(topic)
            listener._send(b"PING\r\n")
            listener._wait_for_pong()  # the server has the subscription

            # {"v": [1, 1, ..., 42]}: one matching row per message.
            batch = b"\x81\xa1v\xdc" + struct.pack(">H", rows) + b"\x01" * (rows - 1) + b"\x2a"
            for _ in range(messages):
                client.publish("in", batch)
            deadline = time.monotonic() + 30
            while True:
                stats = client.request("sidecar.stats", {})
                if stats["received"] >= messages:
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError(f"sidecar did not receive every message: {stats}")
            # Drops while running are the publish limit doing its job; none may be added at shutdown.
            expected = messages - stats["publish_tasks_dropped"]
            sidecar.send_signal(signal.SIGTERM)
            returncode = sidecar.wait(timeout=60)

            delivered = 0
            # The sidecar has exited, so everything it published is already at the server.
            deadline = time.monotonic() + 10
            try:
                while delivered < expected and time.monotonic() < deadline:
                    if listener.read_message(2) is not None:  # None: a PING, or a timeout
                        delivered += 1
            except OSError:
                pass  # the stream can't be read again after a timeout
            if returncode != 0 or delivered != expected:
                raise AssertionError(
                    f"status {returncode}, {delivered} of {expected} matches delivered "
                    f"({stats['queue_depth']} were queued at SIGTERM):\n{sidecar_log.read_text()}")
        finally:
            for c in clients:
                c.close()
            if sidecar is not None and sidecar.poll() is None:
                sidecar.kill()
                sidecar.wait(timeout=5)
            if server is not None:
                stop_process(server, "nats-server")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--nats-server", required=True, type=Path)
    parser.add_argument("--sidecar", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args()

    check_bad_command_lines(args.sidecar, args.config)
    check_refused_startup_exits_nonzero(args.nats_server, args.sidecar, args.config)
    check_shutdown_publishes_the_queue(args.nats_server, args.sidecar)

    port = free_port()
    server = None
    sidecar = None
    client = None

    with tempfile.TemporaryDirectory(prefix="nats-sidecar-integration-") as temp:
        temp_path = Path(temp)
        server_log = temp_path / "nats-server.log"
        sidecar_logs = [temp_path / "sidecar-1.log", temp_path / "sidecar-2.log"]

        try:
            with server_log.open("w") as output:
                server = subprocess.Popen(
                    [
                        str(args.nats_server),
                        "-js",
                        "-p",
                        str(port),
                        "-sd",
                        str(temp_path / "store"),
                    ],
                    stdout=output,
                    stderr=subprocess.STDOUT,
                )
            wait_for_log(server, server_log, "Server is ready")

            def start_sidecar(log_path: Path) -> subprocess.Popen:
                output = log_path.open("w")
                process = subprocess.Popen(
                    [
                        str(args.sidecar),
                        "-c",
                        str(args.config),
                        "-p",
                        str(port),
                        "--lease-bucket",
                        "sidecar-integration-leases",
                        "--lease-ttl",
                        "30",
                        "--lease-check-interval",
                        "1",
                        "--workers",
                        "2",
                        "--stats-interval",
                        "60",
                    ],
                    stdout=output,
                    stderr=subprocess.STDOUT,
                )
                output.close()
                wait_for_log(process, log_path, "Sidecar engine started")
                return process

            sidecar = start_sidecar(sidecar_logs[0])
            client = NatsClient("127.0.0.1", port)

            first = client.request(
                "sidecar.subscribe",
                {
                    "expression": "temperature > 30.0",
                    "client_id": "integration-client-1",
                },
            )
            if first.get("id") != 1 or first.get("lease_key") != "1.integration-client-1":
                raise AssertionError(f"unexpected first subscription reply: {first}")

            stop_process(sidecar, "first sidecar")
            sidecar = None
            client.close()
            client = None

            sidecar = start_sidecar(sidecar_logs[1])
            wait_for_log(sidecar, sidecar_logs[1], "restored 1 active lease(s)")
            client = NatsClient("127.0.0.1", port)

            second = client.request(
                "sidecar.subscribe",
                {
                    "expression": "severity = 5",
                    "client_id": "integration-client-2",
                },
            )
            if second.get("id") != 2:
                raise AssertionError(f"restored ID sequence was not preserved: {second}")

            # Used to overflow the stack and kill the process (every process: it is broadcast).
            huge = client.request(
                "sidecar.subscribe",
                {
                    "expression": " and ".join(["temperature > 1.0"] * 30000),
                    "client_id": "integration-client-1",
                },
            )
            if "operators" not in huge.get("error", ""):
                raise AssertionError(f"oversized expression was not rejected: {str(huge)[:200]}")

            for subscription_id, client_id in (
                (1, "integration-client-1"),
                (2, "integration-client-2"),
            ):
                reply = client.request(
                    "sidecar.unsubscribe",
                    {"id": subscription_id, "client_id": client_id},
                )
                if reply != {"id": subscription_id, "removed": True}:
                    raise AssertionError(f"unexpected unsubscribe reply: {reply}")

            print("sidecar JetStream integration test passed")
        except Exception:
            for path in (server_log, *sidecar_logs):
                if path.exists():
                    print(f"\n--- {path.name} ---\n{path.read_text(errors='replace')}")
            raise
        finally:
            if client is not None:
                client.close()
            if sidecar is not None:
                stop_process(sidecar, "sidecar")
            if server is not None:
                stop_process(server, "nats-server")


if __name__ == "__main__":
    main()
