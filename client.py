import base64
import hashlib
import json
import queue
import socket
import threading
import time
import tkinter as tk
import uuid
from datetime import datetime
from pathlib import Path
from tkinter import ttk, messagebox, filedialog

HOST = "127.0.0.1"
PRIMARY_PORT = 5000
BACKUP_PORT = 5001
HEARTBEAT_INTERVAL = 2.0
CONNECT_TIMEOUT = 3.0
RECEIVE_POLL_TIMEOUT = 0.5
FILE_CHUNK_SIZE = 48 * 1024


def timestamp():
    return datetime.now().strftime("%H:%M:%S")


class NetRecoverClientGUI:
    def __init__(self, root):
        self.root = root
        self.root.title("NetRecover — Client Dashboard")
        self.root.geometry("1050x720")
        self.root.minsize(900, 620)

        self.session_id = str(uuid.uuid4())
        self.sequence = 0
        self.events = queue.Queue()
        self.socket_lock = threading.RLock()
        self.state_lock = threading.Lock()
        self.sock = None
        self.active_role = None
        self.connected = False
        self.closing = False
        self.last_heartbeat = "—"
        self.heartbeat_count = 0
        self.receiver_generation = 0
        self.heartbeat_generation = 0

        self._build_ui()
        self._poll_events()
        self.root.protocol("WM_DELETE_WINDOW", self.close)
        self._log("GUI ready. Start the backup and primary servers, then connect.")

    def _build_ui(self):
        style = ttk.Style()
        try:
            style.theme_use("clam")
        except tk.TclError:
            pass
        style.configure("AppTitle.TLabel", font=("Segoe UI", 20, "bold"))
        style.configure("Muted.TLabel", font=("Segoe UI", 10))
        style.configure("CardValue.TLabel", font=("Segoe UI", 14, "bold"))
        style.configure("Action.TButton", font=("Segoe UI", 10, "bold"), padding=7)

        main = ttk.Frame(self.root, padding=16)
        main.pack(fill="both", expand=True)

        header = ttk.Frame(main)
        header.pack(fill="x", pady=(0, 14))
        left = ttk.Frame(header)
        left.pack(side="left", fill="x", expand=True)
        ttk.Label(left, text="NetRecover", style="AppTitle.TLabel").pack(anchor="w")
        ttk.Label(
            left,
            text="Fault Detection • Heartbeat Monitoring • Session Recovery",
            style="Muted.TLabel",
        ).pack(anchor="w", pady=(3, 0))
        self.connection_badge = ttk.Label(
            header, text="DISCONNECTED", foreground="#b91c1c"
        )
        self.connection_badge.pack(side="right", padx=8)

        cards = ttk.Frame(main)
        cards.pack(fill="x", pady=(0, 12))
        for col in range(3):
            cards.columnconfigure(col, weight=1)
        self.primary_value = self._card(
            cards, 0, "PRIMARY SERVER", "Disconnected", f"{HOST}:{PRIMARY_PORT}"
        )
        self.backup_value = self._card(
            cards, 1, "BACKUP SERVER", "Standby", f"{HOST}:{BACKUP_PORT}"
        )
        self.heartbeat_value = self._card(
            cards, 2, "HEARTBEAT", "Waiting", f"Interval: {HEARTBEAT_INTERVAL:g}s"
        )

        controls = ttk.LabelFrame(main, text="Connection & Recovery", padding=10)
        controls.pack(fill="x", pady=(0, 12))
        ttk.Label(controls, text="Connect to:").pack(side="left", padx=(0, 6))
        self.target_var = tk.StringVar(value="Primary")
        self.target_combo = ttk.Combobox(
            controls,
            textvariable=self.target_var,
            values=("Primary", "Backup"),
            state="readonly",
            width=11,
        )
        self.target_combo.pack(side="left", padx=(0, 8))
        self.connect_button = ttk.Button(
            controls, text="Connect", style="Action.TButton", command=self.connect_clicked
        )
        self.connect_button.pack(side="left", padx=4)
        self.disconnect_button = ttk.Button(
            controls, text="Disconnect", command=self.disconnect, state="disabled"
        )
        self.disconnect_button.pack(side="left", padx=4)
        self.failover_button = ttk.Button(
            controls, text="Try Backup / Failover", command=self.try_backup
        )
        self.failover_button.pack(side="left", padx=4)
        self.status_button = ttk.Button(
            controls, text="Refresh Status", command=self.request_status, state="disabled"
        )
        self.status_button.pack(side="left", padx=4)

        body = ttk.Frame(main)
        body.pack(fill="both", expand=True)
        body.columnconfigure(0, weight=3)
        body.columnconfigure(1, weight=2)
        body.rowconfigure(0, weight=1)

        chat = ttk.LabelFrame(body, text="Two-way Messaging", padding=10)
        chat.grid(row=0, column=0, sticky="nsew", padx=(0, 10))
        chat.rowconfigure(0, weight=1)
        chat.columnconfigure(0, weight=1)
        self.chat_text = tk.Text(
            chat, wrap="word", state="disabled", height=16,
            font=("Consolas", 10), bg="#f8fafc"
        )
        self.chat_text.grid(row=0, column=0, sticky="nsew")
        chat_scroll = ttk.Scrollbar(chat, orient="vertical", command=self.chat_text.yview)
        chat_scroll.grid(row=0, column=1, sticky="ns")
        self.chat_text.configure(yscrollcommand=chat_scroll.set)

        send_row = ttk.Frame(chat)
        send_row.grid(row=1, column=0, columnspan=2, sticky="ew", pady=(10, 0))
        send_row.columnconfigure(0, weight=1)
        self.message_var = tk.StringVar()
        self.message_entry = ttk.Entry(send_row, textvariable=self.message_var)
        self.message_entry.grid(row=0, column=0, sticky="ew", padx=(0, 8))
        self.message_entry.bind("<Return>", lambda _event: self.send_message())
        self.send_button = ttk.Button(
            send_row, text="Send", style="Action.TButton",
            command=self.send_message, state="disabled"
        )
        self.send_button.grid(row=0, column=1, padx=(0, 6))
        self.file_button = ttk.Button(
            send_row, text="Send File", style="Action.TButton",
            command=self.choose_file, state="disabled"
        )
        self.file_button.grid(row=0, column=2)

        side = ttk.Frame(body)
        side.grid(row=0, column=1, sticky="nsew")
        side.rowconfigure(1, weight=1)
        side.columnconfigure(0, weight=1)

        metrics = ttk.LabelFrame(side, text="Live Metrics", padding=10)
        metrics.grid(row=0, column=0, sticky="ew", pady=(0, 10))
        self.connection_metric = tk.StringVar(value="Connection: disconnected")
        self.heartbeat_metric = tk.StringVar(value="Last heartbeat ACK: —")
        self.count_metric = tk.StringVar(value="Heartbeat ACKs: 0")
        self.session_metric = tk.StringVar(value=f"Session: {self.session_id[:8]}…")
        for variable in (
            self.connection_metric,
            self.heartbeat_metric,
            self.count_metric,
            self.session_metric,
        ):
            ttk.Label(metrics, textvariable=variable, wraplength=300).pack(
                anchor="w", pady=3
            )

        log_frame = ttk.LabelFrame(side, text="Event Log", padding=10)
        log_frame.grid(row=1, column=0, sticky="nsew")
        log_frame.rowconfigure(0, weight=1)
        log_frame.columnconfigure(0, weight=1)
        self.log_text = tk.Text(
            log_frame, wrap="word", state="disabled", height=12,
            font=("Consolas", 9), bg="#f8fafc"
        )
        self.log_text.grid(row=0, column=0, sticky="nsew")
        log_scroll = ttk.Scrollbar(log_frame, orient="vertical", command=self.log_text.yview)
        log_scroll.grid(row=0, column=1, sticky="ns")
        self.log_text.configure(yscrollcommand=log_scroll.set)

    def _card(self, parent, col, heading, value, detail):
        frame = ttk.LabelFrame(parent, text=heading, padding=12)
        frame.grid(row=0, column=col, sticky="ew", padx=5)
        label = ttk.Label(frame, text=value, style="CardValue.TLabel")
        label.pack(anchor="w")
        ttk.Label(frame, text=detail).pack(anchor="w", pady=(3, 0))
        return label

    def _log(self, message):
        self.events.put(("log", f"[{timestamp()}] {message}"))

    def _chat(self, who, message):
        self.events.put(("chat", f"[{timestamp()}] {who}: {message}"))

    def _poll_events(self):
        try:
            while True:
                kind, line = self.events.get_nowait()
                widget = self.log_text if kind == "log" else self.chat_text
                widget.configure(state="normal")
                widget.insert("end", line + "\n")
                widget.see("end")
                widget.configure(state="disabled")
        except queue.Empty:
            pass
        if not self.closing:
            self.root.after(100, self._poll_events)

    def connect_clicked(self):
        role = self.target_var.get().lower()
        port = PRIMARY_PORT if role == "primary" else BACKUP_PORT
        threading.Thread(
            target=self._connect_worker, args=(role, port, False), daemon=True
        ).start()

    def try_backup(self):
        self._log("Manual failover requested; connecting to backup.")
        threading.Thread(
            target=self._connect_worker, args=("backup", BACKUP_PORT, True), daemon=True
        ).start()

    def _connect_worker(self, role, port, is_failover):
        self._log(f"Connecting to {role} at {HOST}:{port}...")
        try:
            new_sock = socket.create_connection((HOST, port), timeout=CONNECT_TIMEOUT)
            new_sock.settimeout(RECEIVE_POLL_TIMEOUT)
        except OSError as exc:
            self._log(f"Could not connect to {role}: {exc}")
            self._chat("SYSTEM", f"Could not connect to {role}: {exc}")
            return

        with self.socket_lock:
            old_sock = self.sock
            self.sock = new_sock
            self.active_role = role
            self.connected = True
            self.receiver_generation += 1
            generation = self.receiver_generation
            self.heartbeat_generation += 1
            heartbeat_generation = self.heartbeat_generation

        if old_sock:
            try:
                old_sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                old_sock.close()
            except OSError:
                pass

        try:
            self._send_json(
                {"type": "HELLO", "session_id": self.session_id, "client": "NetRecoverGUI"}
            )
            self._send_json({"type": "RESUME", "session_id": self.session_id})
        except (OSError, ConnectionError) as exc:
            self._log(f"Initial handshake failed: {exc}")
            self._mark_disconnected(generation, f"Handshake failed: {exc}")
            return

        self._log(f"Connected to {role}.")
        self._chat("SYSTEM", f"Connected to {role} server.")
        if is_failover:
            self._log("Backup connection established; session resume requested.")
        self.root.after(0, self._set_connected_ui, True, role)

        threading.Thread(
            target=self._receiver_loop, args=(generation,), daemon=True
        ).start()
        threading.Thread(
            target=self._heartbeat_loop, args=(heartbeat_generation,), daemon=True
        ).start()

    def _send_json(self, payload):
        encoded = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        with self.socket_lock:
            if not self.sock or not self.connected:
                raise ConnectionError("Not connected")
            self.sock.sendall(encoded)

    def _receiver_loop(self, generation):
        buffer = b""
        while not self.closing:
            with self.socket_lock:
                if generation != self.receiver_generation or not self.connected or not self.sock:
                    return
                current_sock = self.sock
            try:
                chunk = current_sock.recv(4096)
                if not chunk:
                    self._mark_disconnected(generation, "Server closed the connection.")
                    return
                buffer += chunk
                while b"\n" in buffer:
                    raw, buffer = buffer.split(b"\n", 1)
                    if not raw:
                        continue
                    try:
                        message = json.loads(raw.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        self._log("Received malformed JSON from server.")
                        continue
                    self._handle_server_message(message)
            except socket.timeout:
                continue
            except OSError as exc:
                self._mark_disconnected(generation, f"Connection lost: {exc}")
                return

    def _handle_server_message(self, message):
        kind = str(message.get("type", "MESSAGE")).upper()
        if kind == "HEARTBEAT_ACK":
            self.heartbeat_count += 1
            self.last_heartbeat = timestamp()
            self.root.after(0, self._update_heartbeat_ui)
            self._log("Heartbeat acknowledged by server.")
        elif kind in ("MESSAGE", "SERVER_MESSAGE", "NOTICE", "BROADCAST"):
            text = message.get("data", message.get("text", message.get("message", str(message))))
            role = (self.active_role or "server").upper()
            self._chat(role, str(text))
            self._log(f"Received message from {role}.")
        elif kind == "RESUME_ACK":
            # The server's checkpoint is authoritative after reconnect/failover.
            try:
                last_seq = int(message.get("last_seq", 0))
            except (TypeError, ValueError):
                last_seq = 0
            with self.socket_lock:
                self.sequence = max(self.sequence, last_seq)
            self._log(f"Session resumed on {message.get('role', self.active_role)}; last sequence: {self.sequence}")
        elif kind == "ACK":
            self._log(
                f"Message acknowledged by {message.get('role', self.active_role)} "
                f"(seq={message.get('seq')}, last_seq={message.get('last_seq')})."
            )
        elif kind in ("FILE_ACK", "FILE_SAVED_REPLICATION_FAILED"):
            filename = message.get("filename", "file")
            detail = message.get("message", "")
            self._log(f"File transfer result: {kind} — {filename}. {detail}")
            self._chat("SYSTEM", f"{filename}: {detail}")
        elif kind in ("FILE_ERROR",):
            error_text = message.get("message", "File transfer error")
            self._log(f"File transfer error: {error_text}")
            self._chat("SERVER", f"FILE ERROR: {error_text}")
        elif kind == "FILE_START_ACK":
            self._log(f"Server accepted file transfer (ID {message.get('transfer_id', 'unknown')}).")
        elif kind == "STATUS_ACK":
            self._log(
                "Server status: "
                f"role={message.get('role')}, sessions={message.get('sessions')}, "
                f"messages={message.get('messages')}, replication={message.get('replication')}"
            )
        elif kind == "ERROR":
            error_text = message.get("message", "Unknown server error")
            self._chat((self.active_role or "SERVER").upper(), f"ERROR: {error_text}")
            self._log(f"Server error: {error_text}")
        elif kind in ("HELLO_ACK", "DATA_ACK", "STATUS"):
            self._log(f"Server response: {message}")
        else:
            text = message.get("text", message.get("message"))
            if text is not None:
                self._chat((self.active_role or "server").upper(), str(text))
            self._log(f"Received packet: {message}")

    def _heartbeat_loop(self, generation):
        while not self.closing:
            time.sleep(HEARTBEAT_INTERVAL)
            with self.socket_lock:
                if generation != self.heartbeat_generation or not self.connected:
                    return
            try:
                self._send_json({"type": "HEARTBEAT"})
                self._log("Heartbeat sent.")
            except (OSError, ConnectionError) as exc:
                self._log(f"Heartbeat send failed: {exc}")
                with self.socket_lock:
                    current_generation = self.receiver_generation
                self._mark_disconnected(current_generation, "Heartbeat failed.")
                return

    def send_message(self):
        text = self.message_var.get().strip()
        if not text:
            return
        if text.lower() == "/status":
            self.request_status()
            self.message_var.set("")
            return
        with self.socket_lock:
            if not self.connected:
                messagebox.showwarning("Not connected", "Connect to a server first.")
                return
            self.sequence += 1
            sequence = self.sequence
        packet = {
            "type": "DATA",
            "session_id": self.session_id,
            "seq": sequence,
            "data": text,
        }
        try:
            self._send_json(packet)
            self._chat("CLIENT", text)
            self.message_var.set("")
        except (OSError, ConnectionError) as exc:
            self._log(f"Message send failed: {exc}")
            messagebox.showerror("Send failed", str(exc))

    def choose_file(self):
        with self.socket_lock:
            if not self.connected:
                messagebox.showwarning("Not connected", "Connect to a server first.")
                return
        path = filedialog.askopenfilename(title="Choose a file to send")
        if not path:
            return
        threading.Thread(target=self._send_file_worker, args=(path,), daemon=True).start()

    def _send_file_worker(self, path):
        """Upload a local file using the server's chunked JSON protocol."""
        try:
            # The file dialog returns a string path. Convert it once to pathlib.Path.
            file_path = Path(str(path)).expanduser()
            if not file_path.exists() or not file_path.is_file():
                raise FileNotFoundError(f"File does not exist or is not a regular file: {file_path}")

            file_size = file_path.stat().st_size
            digest = hashlib.sha256()
            with file_path.open("rb") as source:
                for chunk in iter(lambda: source.read(FILE_CHUNK_SIZE), b""):
                    digest.update(chunk)
            sha256 = digest.hexdigest()

            self._log(f"Starting file transfer: {file_path.name} ({file_size} bytes)")
            self._send_json({
                "type": "FILE_START",
                "filename": file_path.name,
                "size": int(file_size),
                "sha256": str(sha256),
            })

            sent = 0
            with file_path.open("rb") as source:
                for chunk in iter(lambda: source.read(FILE_CHUNK_SIZE), b""):
                    self._send_json({
                        "type": "FILE_CHUNK",
                        "data": base64.b64encode(chunk).decode("ascii"),
                    })
                    sent += len(chunk)

            if sent != file_size:
                raise OSError(f"File changed during upload (expected {file_size} bytes, read {sent})")

            self._send_json({"type": "FILE_END"})
            self._chat("CLIENT", f"File upload sent: {file_path.name} ({sent} bytes)")
            self._log(f"File data sent: {file_path.name}; waiting for server verification.")
        except (OSError, ConnectionError, ValueError, TypeError) as exc:
            error = str(exc)
            self._log(f"File transfer failed: {error}")
            self.root.after(0, lambda error=error: messagebox.showerror("File transfer failed", error))
        except Exception as exc:
            # Report unexpected path/type errors visibly instead of silently killing the worker.
            error = f"Unexpected file-transfer error: {type(exc).__name__}: {exc}"
            self._log(error)
            self.root.after(0, lambda error=error: messagebox.showerror("File transfer failed", error))

    def request_status(self):
        try:
            self._send_json({
                "type": "STATUS",
                "session_id": self.session_id,
            })
            self._log("Status request sent.")
        except (OSError, ConnectionError) as exc:
            self._log(f"Status request failed: {exc}")

    def _mark_disconnected(self, generation, reason):
        with self.socket_lock:
            if generation != self.receiver_generation:
                return
            sock = self.sock
            self.sock = None
            self.connected = False
            self.active_role = None
            self.heartbeat_generation += 1
        if sock:
            try:
                sock.close()
            except OSError:
                pass
        self._log(reason)
        self._chat("SYSTEM", "Connection lost.")
        self.root.after(0, self._set_connected_ui, False, None)
        # Automatic failover only when the primary connection was lost.
        # Manual connect failures do not trigger a loop.
        if not self.closing:
            self._log("Attempting automatic failover to backup...")
            threading.Thread(
                target=self._auto_failover, daemon=True
            ).start()

    def _auto_failover(self):
        # Try backup a few times so a brief startup race doesn't prevent recovery.
        for attempt in range(1, 4):
            if self.closing:
                return
            with self.socket_lock:
                if self.connected:
                    return
            self._log(f"Backup reconnect attempt {attempt}/3.")
            try:
                sock = socket.create_connection((HOST, BACKUP_PORT), timeout=CONNECT_TIMEOUT)
                sock.close()
                self._connect_worker("backup", BACKUP_PORT, True)
                with self.socket_lock:
                    if self.connected:
                        return
            except OSError as exc:
                self._log(f"Backup not available yet: {exc}")
            time.sleep(1.0)
        self._log("Automatic failover did not connect. Use 'Try Backup / Failover' to retry.")

    def disconnect(self):
        with self.socket_lock:
            self.receiver_generation += 1
            self.heartbeat_generation += 1
            sock = self.sock
            self.sock = None
            self.connected = False
            self.active_role = None
        if sock:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass
        self.root.after(0, self._set_connected_ui, False, None)
        self._log("Disconnected by user.")

    def _set_connected_ui(self, connected, role):
        self.connection_badge.configure(
            text=f"CONNECTED TO {role.upper()}" if connected and role else "DISCONNECTED",
            foreground="#15803d" if connected else "#b91c1c",
        )
        self.connect_button.configure(state="disabled" if connected else "normal")
        self.disconnect_button.configure(state="normal" if connected else "disabled")
        self.send_button.configure(state="normal" if connected else "disabled")
        self.file_button.configure(state="normal" if connected else "disabled")
        self.status_button.configure(state="normal" if connected else "disabled")
        self.primary_value.configure(
            text=("Connected" if connected and role == "primary" else
                  "Disconnected" if role == "primary" or not connected else "Unknown"),
            foreground="#15803d" if connected and role == "primary" else "#b91c1c",
        )
        self.backup_value.configure(
            text=("Connected" if connected and role == "backup" else
                  "Disconnected" if role == "backup" or not connected else "Standby"),
            foreground="#15803d" if connected and role == "backup" else "#b91c1c",
        )
        self.connection_metric.set(
            "Connection: " + (f"{role} connected" if connected and role else "disconnected")
        )
        if not connected:
            self.heartbeat_value.configure(text="No heartbeat", foreground="#b91c1c")

    def _update_heartbeat_ui(self):
        self.heartbeat_value.configure(text="Healthy", foreground="#15803d")
        self.heartbeat_metric.set(f"Last heartbeat ACK: {self.last_heartbeat}")
        self.count_metric.set(f"Heartbeat ACKs: {self.heartbeat_count}")

    def close(self):
        self.closing = True
        self.disconnect()
        try:
            self.root.destroy()
        except tk.TclError:
            pass


if __name__ == "__main__":
    root = tk.Tk()
    app = NetRecoverClientGUI(root)
    root.mainloop()