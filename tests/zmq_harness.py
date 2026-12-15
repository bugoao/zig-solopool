"""A small adversarial ZMTP PUB transport; payloads use real Core blocks."""
import queue
import socket
import struct
import threading
import time


def frame(flags, payload):
    return bytes([flags, len(payload)]) + payload if len(payload) <= 255 else bytes([flags | 2]) + struct.pack(">Q", len(payload)) + payload


def read_exact(stream, size):
    data = b""
    while len(data) < size:
        chunk = stream.recv(size - len(data))
        if not chunk:
            raise EOFError("ZMTP connection closed")
        data += chunk
    return data


def receive(stream):
    flag = read_exact(stream, 1)[0]
    length = struct.unpack(">Q", read_exact(stream, 8))[0] if flag & 2 else read_exact(stream, 1)[0]
    return flag, read_exact(stream, length)


class Publisher:
    def __init__(self):
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.listener.settimeout(0.2)
        self.url = f"tcp://127.0.0.1:{self.listener.getsockname()[1]}"
        self.actions = queue.Queue()
        self.stopping = threading.Event()
        self.stream = None
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def exchange(self, mode, raw=b""):
        done = threading.Event()
        result = {}
        self.actions.put((mode, raw, done, result))
        assert done.wait(14), f"ZMTP scenario timed out: {mode}"
        if result.get("error"):
            raise result["error"]
        return result

    def run(self):
        while not self.stopping.is_set():
            try:
                stream, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            self.stream = stream
            stream.settimeout(5)
            action = None
            try:
                while not self.stopping.is_set():
                    try:
                        action = self.actions.get(timeout=0.1)
                        break
                    except queue.Empty:
                        pass
                if action is None:
                    break
                mode, raw, done, result = action
                greeting = bytearray(64)
                greeting[0], greeting[8], greeting[9], greeting[10] = 255, 1, 127, 3
                greeting[12:16] = b"NULL"
                assert read_exact(stream, 64)[10] == 3
                if mode == "bad_greeting":
                    greeting[20] = 1
                stream.sendall(greeting)
                if mode == "bad_greeting":
                    assert stream.recv(1) == b""
                    continue
                assert receive(stream)[0] == 4
                socket_type = b"SUB" if mode == "wrong_socket_type" else b"PUB"
                stream.sendall(frame(4, b"\x05READY\x0bSocket-Type\0\0\0\x03" + socket_type))
                if mode == "wrong_socket_type":
                    assert stream.recv(1) == b""
                    continue
                subscriptions = [receive(stream)[1], receive(stream)[1]]
                assert set(subscriptions) == {b"\x01hashblock", b"\x01rawblock"}
                if mode == "oversized":
                    stream.sendall(b"\x02" + struct.pack(">Q", 4000001))
                elif mode == "partial_frame":
                    stream.sendall(b"\x01\x20" + bytes(8))
                    time.sleep(3.5)
                elif mode == "partial_multipart":
                    stream.sendall(frame(1, b"hashblock"))
                    time.sleep(3.8)
                elif mode == "wrong_topic_length":
                    stream.sendall(frame(1, b"rawblock") + frame(1, bytes(32)))
                elif mode == "wrong_sequence":
                    stream.sendall(frame(1, b"hashblock") + frame(1, bytes(32)) + frame(0, bytes(3)))
                elif mode == "valid_fragmented":
                    # Unknown topics cannot produce refreshes. PING context is raw
                    # bytes (without a length prefix) and may be empty.
                    stream.sendall(frame(1, b"unknown") + frame(0, b"ignored") + frame(4, b"\x04PING\0\0"))
                    assert receive(stream) == (4, b"\x04PONG")
                    stream.sendall(frame(4, b"\x04PING\0\0context"))
                    assert receive(stream) == (4, b"\x04PONGcontext")
                    message = frame(1, b"hashblock") + frame(1, bytes(32)) + frame(0, struct.pack("<I", 0))
                    message += frame(1, b"rawblock") + frame(1, raw) + frame(0, struct.pack("<I", 1))
                    for offset in range(0, len(message), 3):
                        stream.sendall(message[offset:offset + 3])
                        time.sleep(0.001)
                    result["notifications"] = 2
                else:
                    raise AssertionError(mode)
                if mode != "valid_fragmented":
                    assert stream.recv(1) == b""
            except (OSError, EOFError, AssertionError) as error:
                if action:
                    action[3]["error"] = error
            finally:
                stream.close()
                if action:
                    action[2].set()

    def close(self):
        self.stopping.set()
        self.listener.close()
        if self.stream:
            try:
                self.stream.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        self.thread.join(timeout=5)


class EventPublisher:
    """Persistent PUB for controlled event-driven template refresh tests."""
    def __init__(self):
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.listener.settimeout(.2)
        self.url = f"tcp://127.0.0.1:{self.listener.getsockname()[1]}"
        self.ready = threading.Event()
        self.stopping = threading.Event()
        self.lock = threading.Lock()
        self.stream = None
        self.sequence = 0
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
            self.stream = stream
            stream.settimeout(3)
            try:
                greeting = bytearray(64)
                greeting[0], greeting[8], greeting[9], greeting[10] = 255, 1, 127, 3
                greeting[12:16] = b"NULL"
                read_exact(stream, 64)
                stream.sendall(greeting)
                receive(stream)
                stream.sendall(frame(4, b"\x05READY\x0bSocket-Type\0\0\0\x03PUB"))
                assert {receive(stream)[1], receive(stream)[1]} == {b"\x01hashblock", b"\x01rawblock"}
                stream.settimeout(.2)
                self.ready.set()
                while not self.stopping.is_set():
                    try:
                        if not stream.recv(1024): break
                    except socket.timeout:
                        continue
            except (OSError, EOFError):
                pass
            finally:
                self.ready.clear()
                stream.close()

    def publish(self, payload, *, topic=b"hashblock"):
        assert self.ready.wait(5), "event PUB not connected"
        with self.lock:
            self.stream.sendall(frame(1, topic) + frame(1, payload) + frame(0, struct.pack("<I", self.sequence)))
            self.sequence = (self.sequence + 1) & 0xffffffff

    def close(self):
        self.stopping.set()
        self.listener.close()
        if self.stream:
            try: self.stream.shutdown(socket.SHUT_RDWR)
            except OSError: pass
        self.thread.join(timeout=5)
