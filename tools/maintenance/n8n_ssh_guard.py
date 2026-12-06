#!/usr/bin/env python3
"""Recycle leaked, idle MySQL SSH sessions from one n8n host (Linux only).

Dry-run by default. Never restarts sshd/MySQL or signals unrelated sessions.
"""
import argparse
from dataclasses import dataclass
import os
from pathlib import Path
import re
import signal
import subprocess
import time


@dataclass(frozen=True)
class Socket:
    state: str
    recv: int
    send: int
    local: str
    peer: str
    pids: frozenset[int]


def parse_ss(output):
    rows = []
    for line in output.splitlines():
        fields = line.split(None, 5)
        if len(fields) not in (5, 6):
            raise ValueError(f"Unrecognised ss row: {line!r}")
        rows.append(Socket(fields[0], int(fields[1]), int(fields[2]),
                           fields[3], fields[4],
                           frozenset(map(int, re.findall(r"pid=(\d+)", fields[5] if len(fields) == 6 else "")))))
    return rows


def snapshot():
    return parse_ss(subprocess.run(
        ["/usr/bin/ss", "-Htnap"], check=True, capture_output=True,
        text=True, timeout=5).stdout)


def eligible(rows, pid, source, threshold):
    owned = [s for s in rows if pid in s.pids]
    transports = [s for s in owned if s.state == "ESTAB"
                  and s.local.endswith(":22")
                  and s.peer.rsplit(":", 1)[0] == source]
    if len(transports) != 1 or transports[0].recv or transports[0].send:
        return False
    leaks = [s for s in owned if s.state == "CLOSE-WAIT"
             and s.local.startswith("127.0.0.1:")
             and s.peer == "127.0.0.1:3306"]
    # Refuse every other socket: established forwards, listeners, other DBs, etc.
    return len(leaks) >= threshold and len(owned) == len(leaks) + 1


def identity(pid):
    proc = Path(f"/proc/{pid}")
    title = (proc / "cmdline").read_bytes().replace(b"\0", b" ").strip()
    if proc.stat().st_uid != 0 or (proc / "exe").resolve().name != "sshd":
        return None
    if title != b"sshd: root":
        return None
    # Any command/subsystem child makes this session ineligible.
    if (proc / "task" / str(pid) / "children").read_text().strip():
        return None
    return (proc / "stat").read_text().rsplit(")", 1)[1].split()[19]


def recycle(pid, source, threshold, apply):
    handle = None
    try:
        handle = os.pidfd_open(pid)
        before = identity(pid)
        if before is None or not eligible(snapshot(), pid, source, threshold):
            return False
        # Repeat immediately before signalling. pidfd prevents PID reuse errors.
        time.sleep(0.2)
        if identity(pid) != before or not eligible(snapshot(), pid, source, threshold):
            return False
        if apply:
            signal.pidfd_send_signal(handle, signal.SIGTERM)
        print(f"{'RECYCLED' if apply else 'WOULD_RECYCLE'} pid={pid} source={source}",
              flush=True)
        return True
    except (FileNotFoundError, ProcessLookupError):
        return False
    finally:
        if handle is not None:
            os.close(handle)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default="212.227.110.239")
    parser.add_argument("--threshold", type=int, default=256)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if args.threshold < 32:
        parser.error("threshold must be at least 32")
    rows = snapshot()
    candidates = {pid for s in rows if s.local.endswith(":22")
                  and s.peer.rsplit(":", 1)[0] == args.source for pid in s.pids}
    changed = 0
    for pid in sorted(candidates):
        if eligible(rows, pid, args.source, args.threshold):
            changed += recycle(pid, args.source, args.threshold, args.apply)
    print(f"Checked {len(candidates)} SSH sessions; recycled={changed if args.apply else 0}",
          flush=True)


if __name__ == "__main__":
    main()
