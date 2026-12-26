"""Small local checkpoint/metrics viewer for NetRecover."""
import json
import time
from pathlib import Path

CHECKPOINT_FILE = Path(__file__).resolve().parent / "data" / "checkpoint.json"
RECEIVED_DIR = Path(__file__).resolve().parent / "received_files"

def main():
    print("NETRECOVER MONITORING DASHBOARD")
    print("===============================")
    if not CHECKPOINT_FILE.exists():
        print("No checkpoint file found yet.")
        print("Start the backup server and send a message from the client.")
        return
    try:
        with CHECKPOINT_FILE.open("r", encoding="utf-8") as f:
            state = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        print(f"Unable to read checkpoint: {exc}")
        return

    sessions = state.get("sessions", {})
    total = sum(item.get("last_seq", 0) for item in sessions.values())
    print(f"Sessions stored: {len(sessions)}")
    print(f"Total acknowledged sequence count: {total}")
    print(f"State last updated: {time.ctime(state.get('updated_at', 0))}")
    print(f"Last replication time: {time.ctime(state['last_replication']) if state.get('last_replication') else 'N/A'}")
    print()
    for session_id, session in sessions.items():
        print(f"Session: {session_id}")
        print(f"  Last sequence: {session.get('last_seq', 0)}")
        for item in session.get("messages", [])[-5:]:
            print(f"  #{item.get('seq')}: {item.get('data')}")
        print()

    print("RECEIVED FILES")
    print("--------------")
    if not RECEIVED_DIR.exists():
        print("No files received yet.")
    else:
        files = sorted(
            (item for item in RECEIVED_DIR.iterdir() if item.is_file() and not item.name.endswith(".part")),
            key=lambda item: item.stat().st_mtime,
            reverse=True,
        )
        if not files:
            print("No files received yet.")
        for item in files[:10]:
            print(f"{item.name} — {item.stat().st_size} bytes")

if __name__ == "__main__":
    main()
