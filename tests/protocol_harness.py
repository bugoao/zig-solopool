"""Local protocol fault injection for the independent real-Core regression."""
from __future__ import annotations

import http.server
import json
import socket
import struct
import threading
from collections import Counter

from integration import sha256d


class RpcProxy:
    def __init__(self, rpc):
        self.reject_submissions = threading.Event()
        self.reject_templates = threading.Event()
        self.reject_tip_probe = threading.Event()
        self.count_lock = threading.Lock()
        self.regular_gbt_calls = 0
        self.calls = Counter()
        self.close_reads = Counter()
        self.longpoll_connections = set()
        self.template_transform = None
        self.submit_result = None
        self.submit_response = None
        self.network_hashrate_result = None
        self.reject_network_hashrate = threading.Event()
        self.network_hashrate_params = []
        self.submit_started = threading.Event()
        self.release_submissions = threading.Event()
        self.release_submissions.set()
        proxy = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def handle(self):
                try:
                    super().handle()
                except ConnectionResetError:
                    # Pool termination deliberately resets in-flight requests.
                    self.close_connection = True

            def log_message(self, *_):
                pass

            def do_POST(self):
                if self.headers.get("Authorization") != rpc.auth:
                    self.send_error(401)
                    return
                request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                status = 200
                method = request["method"]
                params = request.get("params", [])
                is_submit = method == "submitblock"
                is_longpoll = bool(method == "getblocktemplate" and params and isinstance(params[0], dict) and params[0].get("longpollid"))
                with proxy.count_lock:
                    proxy.calls[method, is_longpoll] += 1
                    disconnect = not is_longpoll and proxy.close_reads[method] > 0
                    if disconnect:
                        proxy.close_reads[method] -= 1
                if disconnect:
                    self.close_connection = True
                    return
                try:
                    if is_submit:
                        proxy.submit_started.set()
                        if not proxy.release_submissions.wait(15):
                            raise RuntimeError("Injected submission response timeout")
                    if is_submit and proxy.reject_submissions.is_set():
                        raise RuntimeError("Injected submission outage")
                    if not is_submit and proxy.reject_templates.is_set():
                        raise RuntimeError("Injected template RPC outage")
                    if method == "getbestblockhash" and proxy.reject_tip_probe.is_set():
                        raise RuntimeError("Injected tip probe outage")
                    if method == "getnetworkhashps":
                        with proxy.count_lock:
                            proxy.network_hashrate_params.append(tuple(params))
                        if proxy.reject_network_hashrate.is_set():
                            raise RuntimeError("Injected network hashrate outage")
                    if is_longpoll:
                        with proxy.count_lock:
                            proxy.longpoll_connections.add(self.connection)
                    elif method == "getblocktemplate":
                        with proxy.count_lock:
                            proxy.regular_gbt_calls += 1
                    submit_result = proxy.submit_result if is_submit else None
                    if submit_result is not None:
                        result = submit_result(*params)
                    elif method == "getnetworkhashps" and proxy.network_hashrate_result is not None:
                        result = proxy.network_hashrate_result
                    else:
                        result = rpc(method, *params)
                    if method == "getblocktemplate" and proxy.template_transform:
                        result = proxy.template_transform(result)
                    response = {"jsonrpc": "2.0", "id": request["id"], "result": result, "error": None}
                    if is_submit and proxy.submit_response:
                        response = proxy.submit_response(response)
                except (RuntimeError, OSError, ValueError) as error:
                    status = 503
                    response = {"jsonrpc": "2.0", "id": request["id"], "result": None, "error": {"code": -28, "message": str(error)}}
                finally:
                    if is_longpoll:
                        with proxy.count_lock:
                            proxy.longpoll_connections.discard(self.connection)
                body = json.dumps(response).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError):
                    pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.release_submissions.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)

    def disconnect_longpolls(self):
        with self.count_lock:
            connections = list(self.longpoll_connections)
        for stream in connections:
            try:
                stream.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def close_before_headers(self, method, count):
        with self.count_lock:
            self.close_reads[method] = count

    def call_count(self, method, *, longpoll=False):
        with self.count_lock:
            return self.calls[method, longpoll]


class LocalPeer:
    """Bitcoin v1 transport; headers and compact blocks come from the miner."""

    def __init__(self):
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.listener.settimeout(0.2)
        self.endpoint = f"127.0.0.1:{self.listener.getsockname()[1]}"
        self.ready = threading.Event()
        self.pong_received = threading.Event()
        self.stopping = threading.Event()
        self.lock = threading.Lock()
        self.socket = None
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    @staticmethod
    def frame(command, payload):
        return struct.pack("<I12sI4s", 0xDAB5BFFA, command.encode(), len(payload), sha256d(payload)[:4]) + payload

    def send(self, command, payload):
        if not self.ready.wait(5):
            raise AssertionError("Scripted P2P peer did not complete handshake")
        with self.lock:
            self.socket.sendall(self.frame(command, payload))

    def send_prefix(self, command, payload, prefix_len):
        if not self.ready.wait(5):
            raise AssertionError("Scripted P2P peer did not complete handshake")
        if prefix_len < 0 or prefix_len > len(payload):
            raise ValueError("invalid P2P payload prefix length")
        frame = self.frame(command, payload)
        with self.lock:
            self.socket.sendall(frame[:24 + prefix_len])
        return frame[24 + prefix_len:]

    def send_remainder(self, remainder):
        with self.lock:
            self.socket.sendall(remainder)

    def run(self):
        while not self.stopping.is_set():
            try:
                stream, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            self.socket = stream
            stream.settimeout(0.2)
            buffer = b""
            try:
                while not self.stopping.is_set():
                    try:
                        data = stream.recv(65536)
                    except socket.timeout:
                        continue
                    if not data:
                        break
                    buffer += data
                    while len(buffer) >= 24:
                        magic, command, length, checksum = struct.unpack("<I12sI4s", buffer[:24])
                        if len(buffer) < length + 24:
                            break
                        payload, buffer = buffer[24:24 + length], buffer[24 + length:]
                        assert magic == 0xDAB5BFFA and checksum == sha256d(payload)[:4]
                        command = command.rstrip(b"\0")
                        if command == b"version":
                            version = bytearray(80)
                            struct.pack_into("<iQ", version, 0, 70016, 1033)
                            agent = b"/PythonProtocolRegression:1.0/"
                            version.extend(bytes([len(agent)]) + agent + struct.pack("<iB", 104, 0))
                            stream.sendall(self.frame("version", version) + self.frame("verack", b""))
                        elif command == b"getheaders":
                            self.ready.set()
                        elif command == b"ping":
                            stream.sendall(self.frame("pong", payload))
                        elif command == b"pong":
                            self.pong_received.set()
            except OSError:
                pass
            finally:
                self.ready.clear()
                stream.close()

    def close(self):
        self.stopping.set()
        self.listener.close()
        if self.socket:
            try:
                self.socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.thread.join(timeout=3)


def witness_coinbase(stripped):
    # Speculative empty jobs intentionally omit a witness commitment.
    if b"\x6a\x24\xaa\x21\xa9\xed" not in stripped:
        return stripped
    return stripped[:4] + b"\x00\x01" + stripped[4:-4] + b"\x01\x20" + bytes(32) + stripped[-4:]
