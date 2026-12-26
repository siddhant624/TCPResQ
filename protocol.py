"""Shared newline-delimited JSON protocol helpers for NetRecover."""
import json

def encode_message(payload):
    """Encode one protocol message as a UTF-8 JSON line."""
    return (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")

def decode_message(line):
    """Decode one JSON line into a Python object."""
    return json.loads(line.decode("utf-8"))

def recv_message(reader):
    """Read one complete JSON message from a socket file object."""
    line = reader.readline()
    if not line:
        return None
    return decode_message(line)
