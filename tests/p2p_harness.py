"""Loopback-only Bitcoin v1 peers for protocol/discovery fault injection."""
import ipaddress
import socket
import struct
import threading
from protocol_harness import LocalPeer


def compact(n):
    return bytes([n]) if n < 253 else b"\xfd" + struct.pack("<H", n)


def addr_payload(records, v2=False):
    out = compact(len(records))
    for host, port, timestamp, services in records:
        ip = ipaddress.ip_address(host)
        out += struct.pack("<I", timestamp)
        if v2:
            out += compact(services) + bytes([1 if ip.version == 4 else 2]) + compact(len(ip.packed)) + ip.packed
        else:
            out += struct.pack("<Q", services) + (b"\0" * 10 + b"\xff\xff" + ip.packed if ip.version == 4 else ip.packed)
        out += struct.pack(">H", port)
    return out


class PeerServer:
    def __init__(self, host="127.0.0.1", fault=None, address_command="addrv2", addresses=b"\0", address_prelude=None):
        self.listener = socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET, socket.SOCK_STREAM)
        self.listener.bind((host, 0))
        self.listener.listen()
        self.listener.settimeout(.2)
        self.endpoint = f"[{host}]:{self.listener.getsockname()[1]}" if ":" in host else f"{host}:{self.listener.getsockname()[1]}"
        self.fault, self.address_command, self.addresses = fault, address_command, addresses
        self.address_prelude = address_prelude
        self.stopping = threading.Event()
        self.ready = threading.Event()
        self.pong_received = threading.Event()
        self.lock = threading.Lock()
        self.streams = []
        self.threads = []
        self.connections = 0
        self.getaddr_count = 0
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        while not self.stopping.is_set():
            try:
                stream, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self.lock:
                self.streams.append(stream)
                self.connections += 1
            thread = threading.Thread(target=self.handle, args=(stream, self.fault), daemon=True)
            self.threads.append(thread)
            thread.start()

    def handle(self, stream, fault):
        stream.settimeout(.2)
        buffer = b""
        try:
            while not self.stopping.is_set():
                try:
                    data = stream.recv(65536)
                except socket.timeout:
                    continue
                if not data:
                    return
                buffer += data
                while len(buffer) >= 24:
                    _, command, length, _ = struct.unpack("<I12sI4s", buffer[:24])
                    if len(buffer) < 24 + length:
                        break
                    payload, buffer = buffer[24:24 + length], buffer[24 + length:]
                    command = command.rstrip(b"\0")
                    if command == b"version":
                        version = bytearray(80)
                        struct.pack_into("<iQ", version, 0, 70014 if fault == "old_version" else 70016, 1033)
                        agent = b"/IsolatedMatrix:1.0/"
                        version.extend(bytes([len(agent)]) + agent + struct.pack("<iB", 101, 0))
                        frame = LocalPeer.frame("version", version)
                        if fault == "handshake_stall":
                            self.stopping.wait(20)
                            return
                        if fault == "bad_magic":
                            frame = b"\0" * 4 + frame[4:]
                        elif fault == "bad_checksum":
                            frame = frame[:20] + b"\0" * 4 + frame[24:]
                        elif fault == "command_padding":
                            frame = frame[:12] + b"x" + frame[13:]
                        elif fault == "oversized":
                            frame = frame[:16] + struct.pack("<I", 4000001) + frame[20:24]
                        elif fault == "verack_first":
                            frame = LocalPeer.frame("verack", b"") + frame
                        elif fault == "duplicate_version":
                            frame += frame
                        stream.sendall(frame + LocalPeer.frame("verack", b""))
                    elif command == b"getheaders":
                        self.ready.set()
                        if fault == "bad_ping":
                            stream.sendall(LocalPeer.frame("ping", b"bad"))
                        elif fault == "bad_headers":
                            stream.sendall(LocalPeer.frame("headers", b"\xfd\x01\0"))
                        elif fault == "truncated_inv":
                            stream.sendall(LocalPeer.frame("inv", b"\x01"))
                        elif fault == "truncated_compact":
                            compact = bytearray(LocalPeer.frame("cmpctblock", bytes(89)))
                            compact[20:24] = bytes(4)
                            stream.sendall(compact + LocalPeer.frame("ping", bytes(8)))
                    elif command == b"getaddr":
                        self.getaddr_count += 1
                        if fault == "discovery_stall":
                            continue
                        prelude = LocalPeer.frame(self.address_command, self.address_prelude) if self.address_prelude else b""
                        stream.sendall(prelude + LocalPeer.frame(self.address_command, self.addresses))
                    elif command == b"ping":
                        stream.sendall(LocalPeer.frame("pong", payload))
                    elif command == b"pong":
                        self.pong_received.set()
        except OSError:
            pass
        finally:
            with self.lock:
                self.streams.remove(stream)
            stream.close()

    def send(self, command, payload):
        assert self.ready.wait(10), "peer not ready"
        with self.lock:
            for stream in list(self.streams):
                try:
                    stream.sendall(LocalPeer.frame(command, payload))
                except OSError:
                    pass

    def close(self):
        self.stopping.set()
        self.listener.close()
        with self.lock:
            for stream in self.streams:
                try:
                    stream.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        self.thread.join(timeout=3)
        for thread in self.threads:
            thread.join(timeout=3)
