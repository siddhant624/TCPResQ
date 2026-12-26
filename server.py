"""NetRecover primary/backup server with synchronous checkpoint replication."""
import base64
import hashlib
import json
import os
import socket
import sys
import threading
import time
import uuid
from pathlib import Path

from protocol import encode_message, recv_message

HOST = "127.0.0.1"
PRIMARY_CLIENT_PORT = 5000
BACKUP_CLIENT_PORT = 5001
REPLICATION_PORT = 5002
DATA_DIR = Path(__file__).resolve().parent / "data"
CHECKPOINT_FILE = DATA_DIR / "checkpoint.json"
RECEIVED_DIR = Path(__file__).resolve().parent / "received_files"
FILE_CHUNK_SIZE = 48 * 1024
LOCK = threading.RLock()


def empty_state():
    return {"sessions": {}, "updated_at": time.time(), "last_replication": None}


def load_state():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    try:
        with CHECKPOINT_FILE.open("r", encoding="utf-8") as f:
            state = json.load(f)
        state.setdefault("sessions", {})
        return state
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return empty_state()


def persist_state(state):
    """Atomically persist the local checkpoint file."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    temp = CHECKPOINT_FILE.with_suffix(".tmp")
    with temp.open("w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, CHECKPOINT_FILE)


class NetRecoverServer:
    def __init__(self, role):
        if role not in ("primary", "backup"):
            raise ValueError("role must be 'primary' or 'backup'")
        self.role = role
        self.client_port = PRIMARY_CLIENT_PORT if role == "primary" else BACKUP_CLIENT_PORT
        self.state = load_state()
        self.stop_event = threading.Event()
        self.replication_status = "not applicable" if role == "backup" else "unknown"
        self.active_clients = {}  # socket -> (session_id, send_lock)
        self.clients_lock = threading.RLock()

    def log(self, message):
        print(f"[{self.role.upper()}] {message}", flush=True)

    def replicate_to_backup(self, state_snapshot):
        """Primary sends a complete state snapshot to backup and waits for its ACK."""
        try:
            with socket.create_connection((HOST, REPLICATION_PORT), timeout=2.0) as sock:
                sock.settimeout(2.0)
                reader = sock.makefile("rb")
                sock.sendall(encode_message({"type": "REPLICATE", "state": state_snapshot}))
                response = recv_message(reader)
                if response and response.get("type") == "REPLICATE_ACK":
                    self.replication_status = "healthy"
                    return True
                self.replication_status = "failed"
                return False
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            self.replication_status = "failed"
            self.log(f"Backup replication failed: {exc}")
            return False

    def replicate_file_to_backup(self, file_path, filename, expected_sha256, file_size):
        """Send a completed file to the backup over the replication connection."""
        try:
            with socket.create_connection((HOST, REPLICATION_PORT), timeout=10.0) as sock:
                sock.settimeout(30.0)
                reader = sock.makefile("rb")
                sock.sendall(encode_message({
                    "type": "FILE_REPLICATE_START",
                    "filename": filename,
                    "size": file_size,
                    "sha256": expected_sha256,
                }))
                with open(file_path, "rb") as source:
                    while True:
                        chunk = source.read(FILE_CHUNK_SIZE)
                        if not chunk:
                            break
                        sock.sendall(encode_message({
                            "type": "FILE_REPLICATE_CHUNK",
                            "data": base64.b64encode(chunk).decode("ascii"),
                        }))
                sock.sendall(encode_message({"type": "FILE_REPLICATE_END"}))
                response = recv_message(reader)
                return bool(response and response.get("type") == "FILE_REPLICATE_ACK")
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            self.log(f"File replication failed: {exc}")
            return False

    def handle_replication_connection(self, conn, address):
        with conn:
            reader = conn.makefile("rb")
            try:
                message = recv_message(reader)
                if not message:
                    return
                if message.get("type") == "FILE_REPLICATE_START":
                    filename = Path(str(message.get("filename", "file.bin"))).name
                    expected_size = int(message.get("size", -1))
                    expected_hash = str(message.get("sha256", ""))
                    if expected_size < 0:
                        conn.sendall(encode_message({"type": "ERROR", "message": "Invalid file size"}))
                        return
                    RECEIVED_DIR.mkdir(parents=True, exist_ok=True)
                    temp_path = RECEIVED_DIR / (filename + ".replica.part")
                    digest = hashlib.sha256()
                    received = 0
                    with temp_path.open("wb") as target:
                        while True:
                            part = recv_message(reader)
                            if not part:
                                return
                            if part.get("type") == "FILE_REPLICATE_CHUNK":
                                raw = base64.b64decode(part.get("data", ""), validate=True)
                                target.write(raw)
                                digest.update(raw)
                                received += len(raw)
                            elif part.get("type") == "FILE_REPLICATE_END":
                                break
                            else:
                                raise ValueError("Unexpected packet during file replication")
                    if received != expected_size or digest.hexdigest() != expected_hash:
                        temp_path.unlink(missing_ok=True)
                        conn.sendall(encode_message({"type": "ERROR", "message": "Replicated file integrity check failed"}))
                        return
                    final_path = RECEIVED_DIR / filename
                    os.replace(temp_path, final_path)
                    conn.sendall(encode_message({"type": "FILE_REPLICATE_ACK", "filename": filename}))
                    self.log(f"Replicated file saved: {final_path}")
                    return

                if message.get("type") != "REPLICATE":
                    conn.sendall(encode_message({"type": "ERROR", "message": "Expected REPLICATE or FILE_REPLICATE_START"}))
                    return
                incoming = message.get("state")
                if not isinstance(incoming, dict) or not isinstance(incoming.get("sessions"), dict):
                    conn.sendall(encode_message({"type": "ERROR", "message": "Invalid checkpoint state"}))
                    return
                with LOCK:
                    self.state = incoming
                    self.state["last_replication"] = time.time()
                    persist_state(self.state)
                conn.sendall(encode_message({"type": "REPLICATE_ACK"}))
                self.log(f"Checkpoint replicated from {address[0]}:{address[1]}")
            except (OSError, ValueError, json.JSONDecodeError) as exc:
                self.log(f"Replication connection error: {exc}")

    def replication_listener(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((HOST, REPLICATION_PORT))
            listener.listen(10)
            listener.settimeout(1.0)
            self.log(f"Replication listener on {HOST}:{REPLICATION_PORT}")
            while not self.stop_event.is_set():
                try:
                    conn, address = listener.accept()
                except socket.timeout:
                    continue
                threading.Thread(
                    target=self.handle_replication_connection,
                    args=(conn, address),
                    daemon=True
                ).start()

    def send_client_message(self, conn, payload):
        """Serialize server replies and unsolicited messages on each client socket."""
        with self.clients_lock:
            entry = self.active_clients.get(conn)
        if entry:
            send_lock = entry[1]
        else:
            send_lock = LOCK
        with send_lock:
            conn.sendall(encode_message(payload))

    def console_loop(self):
        """Allow an operator to send messages to clients connected to this server."""
        self.log("Server console ready. Type a message to send it to connected clients.")
        while not self.stop_event.is_set():
            try:
                text = input(f"{self.role.upper()} to client> ").strip()
            except (EOFError, KeyboardInterrupt):
                return
            if not text:
                continue
            if text == "/clients":
                with self.clients_lock:
                    count = len(self.active_clients)
                self.log(f"Connected client sockets: {count}")
                continue
            if text == "/quit":
                self.log("Console input stopped (server remains running).")
                return
            with self.clients_lock:
                clients = list(self.active_clients.items())
            if not clients:
                self.log("No connected clients to receive the message.")
                continue
            sent = 0
            for conn, (session_id, send_lock) in clients:
                try:
                    with send_lock:
                        conn.sendall(encode_message({
                            "type": "SERVER_MESSAGE", "role": self.role,
                            "data": text, "time": time.time()
                        }))
                    sent += 1
                except OSError:
                    pass
            self.log(f"Sent server message to {sent} client(s).")

    def get_session(self, session_id):
        sessions = self.state.setdefault("sessions", {})
        return sessions.setdefault(session_id, {"last_seq": 0, "messages": []})

    def handle_client(self, conn, address):
        with conn:
            conn.settimeout(30)
            reader = conn.makefile("rb")
            client_send_lock = threading.RLock()
            active_session_id = None
            incoming_file = None
            self.log(f"Client connected from {address[0]}:{address[1]}")
            try:
                while not self.stop_event.is_set():
                    request = recv_message(reader)
                    if request is None:
                        break
                    kind = request.get("type")

                    if kind == "HELLO":
                        self.send_client_message(conn, {
                            "type": "HELLO_ACK",
                            "role": self.role,
                            "client_port": self.client_port
                        })

                    elif kind == "HEARTBEAT":
                        self.send_client_message(conn, {
                            "type": "HEARTBEAT_ACK",
                            "role": self.role,
                            "time": time.time()
                        })

                    elif kind == "RESUME":
                        session_id = request.get("session_id")
                        if not session_id:
                            self.send_client_message(conn, {"type": "ERROR", "message": "session_id required"})
                            continue
                        active_session_id = session_id
                        with self.clients_lock:
                            self.active_clients[conn] = (active_session_id, client_send_lock)
                        with LOCK:
                            session = self.get_session(session_id)
                            response = {
                                "type": "RESUME_ACK",
                                "role": self.role,
                                "session_id": session_id,
                                "last_seq": session["last_seq"],
                                "messages": session["messages"][-10:]
                            }
                        self.send_client_message(conn, response)

                    elif kind == "DATA":
                        session_id = request.get("session_id")
                        seq = request.get("seq")
                        text = request.get("data")
                        if not session_id or not isinstance(seq, int) or seq < 1:
                            self.send_client_message(conn, {"type": "ERROR", "message": "Invalid session_id/seq"})
                            continue
                        if not isinstance(text, str):
                            self.send_client_message(conn, {"type": "ERROR", "message": "data must be text"})
                            continue

                        with LOCK:
                            session = self.get_session(session_id)
                            if seq <= session["last_seq"]:
                                # Duplicate retry: return ACK without processing twice.
                                response = {
                                    "type": "ACK", "session_id": session_id,
                                    "seq": seq, "last_seq": session["last_seq"],
                                    "duplicate": True, "role": self.role
                                }
                            elif seq != session["last_seq"] + 1:
                                response = {
                                    "type": "ERROR",
                                    "message": f"Sequence gap: expected {session['last_seq'] + 1}, got {seq}",
                                    "last_seq": session["last_seq"]
                                }
                            else:
                                session["messages"].append({"seq": seq, "data": text, "time": time.time()})
                                session["last_seq"] = seq
                                self.state["updated_at"] = time.time()
                                snapshot = json.loads(json.dumps(self.state))

                                # The primary must get a durable backup ACK before client ACK.
                                if self.role == "primary":
                                    replicated = self.replicate_to_backup(snapshot)
                                    if not replicated:
                                        # Roll back this unreplicated update in primary memory.
                                        self.state = load_state()
                                        self.send_client_message(conn, {
                                            "type": "ERROR",
                                            "message": "Backup unavailable; message not acknowledged. Retry after recovery.",
                                            "last_seq": self.get_session(session_id)["last_seq"]
                                        })
                                        continue
                                persist_state(self.state)
                                response = {
                                    "type": "ACK", "session_id": session_id,
                                    "seq": seq, "last_seq": session["last_seq"],
                                    "duplicate": False, "role": self.role
                                }
                        self.send_client_message(conn, response)

                    elif kind == "FILE_START":
                        if incoming_file:
                            incoming_file["handle"].close()
                            incoming_file["temp_path"].unlink(missing_ok=True)
                        filename = Path(str(request.get("filename", "file.bin"))).name
                        size = request.get("size")
                        expected_hash = request.get("sha256")
                        if not isinstance(size, int) or size < 0 or not isinstance(expected_hash, str):
                            self.send_client_message(conn, {"type": "FILE_ERROR", "message": "Invalid file metadata"})
                            continue
                        RECEIVED_DIR.mkdir(parents=True, exist_ok=True)
                        transfer_id = str(uuid.uuid4())
                        temp_path = RECEIVED_DIR / (transfer_id + ".part")
                        handle = temp_path.open("wb")
                        incoming_file = {
                            "filename": filename, "size": size, "sha256": expected_hash,
                            "received": 0, "digest": hashlib.sha256(),
                            "temp_path": temp_path, "handle": handle,
                        }
                        self.send_client_message(conn, {"type": "FILE_START_ACK", "transfer_id": transfer_id})

                    elif kind == "FILE_CHUNK":
                        if not incoming_file:
                            self.send_client_message(conn, {"type": "FILE_ERROR", "message": "No file transfer has started"})
                            continue
                        try:
                            raw = base64.b64decode(request.get("data", ""), validate=True)
                        except (ValueError, TypeError):
                            self.send_client_message(conn, {"type": "FILE_ERROR", "message": "Invalid file chunk encoding"})
                            continue
                        incoming_file["handle"].write(raw)
                        incoming_file["digest"].update(raw)
                        incoming_file["received"] += len(raw)
                        if incoming_file["received"] > incoming_file["size"]:
                            incoming_file["handle"].close()
                            incoming_file["temp_path"].unlink(missing_ok=True)
                            incoming_file = None
                            self.send_client_message(conn, {"type": "FILE_ERROR", "message": "Received more bytes than declared"})
                            continue

                    elif kind == "FILE_END":
                        if not incoming_file:
                            self.send_client_message(conn, {"type": "FILE_ERROR", "message": "No file transfer has started"})
                            continue
                        transfer = incoming_file
                        incoming_file = None
                        transfer["handle"].flush()
                        os.fsync(transfer["handle"].fileno())
                        transfer["handle"].close()
                        actual_hash = transfer["digest"].hexdigest()
                        if transfer["received"] != transfer["size"] or actual_hash != transfer["sha256"]:
                            transfer["temp_path"].unlink(missing_ok=True)
                            self.send_client_message(conn, {"type": "FILE_ERROR", "message": "File size or SHA-256 verification failed"})
                            continue
                        final_path = RECEIVED_DIR / transfer["filename"]
                        # Avoid overwriting an existing file with the same name.
                        if final_path.exists():
                            final_path = RECEIVED_DIR / f"{final_path.stem}_{uuid.uuid4().hex[:8]}{final_path.suffix}"
                        os.replace(transfer["temp_path"], final_path)
                        replicated = True
                        if self.role == "primary":
                            replicated = self.replicate_file_to_backup(
                                final_path, final_path.name, actual_hash, transfer["size"]
                            )
                        self.send_client_message(conn, {
                            "type": "FILE_ACK" if replicated else "FILE_SAVED_REPLICATION_FAILED",
                            "filename": final_path.name,
                            "size": transfer["size"],
                            "sha256": actual_hash,
                            "role": self.role,
                            "message": "File saved and verified." if replicated else "File saved on primary, but backup replication failed.",
                        })
                        self.log(f"Received file {final_path.name} ({transfer['size']} bytes); replicated={replicated}")

                    elif kind == "STATUS":
                        with LOCK:
                            sessions = self.state.get("sessions", {})
                            total_messages = sum(s.get("last_seq", 0) for s in sessions.values())
                            response = {
                                "type": "STATUS_ACK", "role": self.role,
                                "sessions": len(sessions),
                                "messages": total_messages,
                                "replication": self.replication_status
                            }
                        self.send_client_message(conn, response)

                    else:
                        self.send_client_message(conn, {"type": "ERROR", "message": "Unknown message type"})

            except (OSError, ValueError, json.JSONDecodeError) as exc:
                self.log(f"Client connection ended: {exc}")
            finally:
                if incoming_file:
                    try:
                        incoming_file["handle"].close()
                        incoming_file["temp_path"].unlink(missing_ok=True)
                    except OSError:
                        pass
                with self.clients_lock:
                    self.active_clients.pop(conn, None)
                self.log(f"Client disconnected: {address[0]}:{address[1]}")

    def client_listener(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((HOST, self.client_port))
            listener.listen(20)
            listener.settimeout(1.0)
            self.log(f"Client listener on {HOST}:{self.client_port}")
            while not self.stop_event.is_set():
                try:
                    conn, address = listener.accept()
                except socket.timeout:
                    continue
                threading.Thread(
                    target=self.handle_client,
                    args=(conn, address),
                    daemon=True
                ).start()

    def run(self):
        self.log(f"Starting NetRecover {self.role} server")
        if self.role == "backup":
            threading.Thread(target=self.replication_listener, daemon=True).start()
        threading.Thread(target=self.console_loop, daemon=True).start()
        try:
            self.client_listener()
        except KeyboardInterrupt:
            self.log("Shutdown requested")
        finally:
            self.stop_event.set()


def main():
    if len(sys.argv) != 2 or sys.argv[1].lower() not in ("primary", "backup"):
        print("Usage: python server.py primary")
        print("   or: python server.py backup")
        raise SystemExit(2)
    NetRecoverServer(sys.argv[1].lower()).run()


if __name__ == "__main__":
    main()
