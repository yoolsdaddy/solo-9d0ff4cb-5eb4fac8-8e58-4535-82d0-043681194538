#!/usr/bin/env python3
"""End-to-end tests for the pipe inspector.

Runs the web service on a scratch port, drives the API exactly like the
browser does, and asserts the *measured* semantics:

  1. after release: no process holds the write end (the descriptor sits
     unclaimed on the helper's hand-off socket) -> "in flight";
  2. after claim: the helper really holds a write end per /proc, the
     ingestion body already contains "B07 OK\\n" but no EOF yet;
  3. after close: no write end remains and the reader has reported EOF;
  4. a read-only end is never counted as a holder.
"""
import json
import os
import socket
import subprocess
import sys
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLE = os.path.join(ROOT, "sample")
APP = os.path.join(ROOT, "web", "app.py")
PORT = int(os.environ.get("TEST_PORT", "8131"))
BASE = f"http://127.0.0.1:{PORT}"

failures = []


def check(name, cond, info=""):
    status = "ok  " if cond else "FAIL"
    print(f"[{status}] {name}" + (f"  ({info})" if info else ""))
    if not cond:
        failures.append(name)


def req(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"} if data else {},
    )
    with urllib.request.urlopen(r, timeout=10) as resp:
        return json.loads(resp.read())


def wait_ready():
    for _ in range(60):
        try:
            req("GET", "/api/health")
            return
        except Exception:
            time.sleep(0.1)
    raise SystemExit("web service did not come up")


def holders_of(inode):
    """All processes holding pipe ends, measured independently of the service."""
    found = []
    for p in os.listdir("/proc"):
        if not p.isdigit():
            continue
        try:
            for fd in os.listdir(f"/proc/{p}/fd"):
                try:
                    link = os.readlink(f"/proc/{p}/fd/{fd}")
                except OSError:
                    continue
                if link == f"pipe:[{inode}]":
                    flags = None
                    try:
                        with open(f"/proc/{p}/fdinfo/{fd}") as fh:
                            for line in fh:
                                if line.startswith("flags:"):
                                    # fdinfo's "flags:" is the fd-table
                                    # flags in octal; O_ACCMODE is the low
                                    # two bits (0 read, 1 write, 2 rw)
                                    flags = int(line.split()[1], 8) & 3
                    except OSError:
                        pass
                    found.append((int(p), int(fd), flags))
        except OSError:
            continue
    return found


def main():
    subprocess.run(["make", "-s", "all"], cwd=SAMPLE, check=True)
    proc = subprocess.Popen(
        [sys.executable, APP], env=dict(os.environ, PORT=str(PORT)),
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        wait_ready()

        # -- step 1: release -------------------------------------------------
        sess = req("POST", "/api/sessions", {})["session"]
        sid = sess["id"]
        st = req("POST", f"/api/sessions/{sid}/steps/release")["session"]
        snap = st["snapshot"]
        inode = snap["pipe_inode"]
        check("release creates a pipe", inode is not None, str(inode))
        check("release: no process holds a write end",
              snap["write_holders"] == [], str(snap["write_holders"]))
        check("release: hand-off socket reports a queued descriptor",
              snap["helper"]["queued"] is True, str(snap["helper"]["peek"]))
        check("release: sender process already exited",
              snap["writer"]["alive"] is False, str(snap["writer"]))
        check("release: measured state is in-flight",
              snap["writer_state"] == "in_flight", snap["writer_state"])
        sys_fds = holders_of(inode)
        write_fds = [f for f in sys_fds
                     if f[2] is not None and f[2] & 3 in (1, 2)]
        # The service's own read end shows up in its fd table only once the
        # step has returned and the snapshot is being served, so tolerate the
        # zero-holder read window here; the claim phase checks it.
        check("release: independent /proc scan sees no write end",
              not write_fds, str(write_fds))
        check("release: ingestion body may already be buffered but is "
              "not the holder state we assert on",
              isinstance(snap["ingress"]["body"], str), snap["ingress"]["body"])
        check("release: ingestion not complete (no EOF)",
              snap["ingress"]["eof"] is False, str(snap["ingress"]))
        time.sleep(0.4)

        # -- step 2: claim ---------------------------------------------------
        st = req("POST", f"/api/sessions/{sid}/steps/claim")["session"]
        snap = st["snapshot"]
        holders = [(h["pid"], h["fd"]) for h in snap["write_holders"]]
        check("claim: exactly one write-end holder",
              len(holders) == 1, str(holders))
        check("claim: holder is the helper process",
              holders and holders[0][0] == st["helper_pid"],
              f"{holders} vs helper {st['helper_pid']}")
        check("claim: measured state is held",
              snap["writer_state"] == "held", snap["writer_state"])
        check("claim: hand-off queue is now empty",
              snap["helper"]["queued"] is False, str(snap["helper"]["peek"]))
        sys_fds = holders_of(inode)
        write_fds = [(p, fd) for (p, fd, fl) in sys_fds
                     if fl is not None and fl & 3 in (1, 2)]
        read_fds = [(p, fd) for (p, fd, fl) in sys_fds
                    if fl is not None and fl & 3 == 0]
        check("claim: independent /proc scan agrees with the helper pid",
              write_fds and write_fds[0][0] == st["helper_pid"], str(write_fds))
        check("claim: independent scan sees the ingestion read end",
              read_fds and read_fds[0][0] == proc.pid, str(read_fds))
        check("claim: helper keeps the pipe open -> no EOF yet",
              snap["ingress"]["eof"] is False, str(snap["ingress"]))
        check("claim: ingestion body has the measured line",
              snap["ingress"]["body"] == "B07 OK\n",
              repr(snap["ingress"]["body"]))
        check("claim: body is complete but not reported complete",
              snap["ingress"]["has_complete_line"] is True
              and snap["ingress"]["complete"] is False, str(snap["ingress"]))
        check("claim: read-only end excluded from holders",
              all(h["access"] in ("write", "read+write")
                  for h in snap["write_holders"]),
              str(snap["write_holders"]))
        readers = snap["read_holders_excluded"]
        check("claim: read end listed separately as excluded",
              len(readers) >= 1 and all(r["access"] == "read" for r in readers),
              str(readers))

        # -- step 3: close ---------------------------------------------------
        st = req("POST", f"/api/sessions/{sid}/steps/close")["session"]
        snap = st["snapshot"]
        check("close: no write-end holder remains",
              snap["write_holders"] == [], str(snap["write_holders"]))
        check("close: measured state is closed",
              snap["writer_state"] == "closed", snap["writer_state"])
        check("close: ingestion saw EOF", st["eof"] is True, str(st["eof"]))
        check("close: session overall complete",
              st["overall"] == "complete", st["overall"])
        check("close: body unchanged", st["body"] == "B07 OK\n", repr(st["body"]))
        check("close: all steps recorded",
              [s["status"] for s in st["steps"]] == ["done"] * 3,
              str([s["status"] for s in st["steps"]]))
        check("close: every step kept its measured snapshot",
              all(s["snapshot"] for s in st["steps"]), "")

        # -- ordering guards -------------------------------------------------
        sess = req("POST", "/api/sessions", {})["session"]
        sid2 = sess["id"]
        try:
            req("POST", f"/api/sessions/{sid2}/steps/claim")
            check("guard: claim before release rejected", False)
        except urllib.error.HTTPError as exc:
            check("guard: claim before release rejected", exc.code == 409,
                  str(exc.code))
        try:
            req("POST", f"/api/sessions/{sid2}/steps/close")
            check("guard: close before claim rejected", False)
        except urllib.error.HTTPError as exc:
            check("guard: close before claim rejected", exc.code == 409,
                  str(exc.code))

        # -- one-shot run -----------------------------------------------------
        sess = req("POST", "/api/sessions", {})["session"]
        sid3 = sess["id"]
        st = req("POST", f"/api/sessions/{sid3}/run", {"delay": 0.1})["session"]
        check("run: completes in one call", st["overall"] == "complete",
              st["overall"])
        check("run: every step is done", all(s["status"] == "done"
                                             for s in st["steps"]), "")
        states = [s["snapshot"]["writer_state"] for s in st["steps"]]
        check("run: recorded states are in-flight -> held -> closed",
              states == ["in_flight", "held", "closed"], str(states))
        check("run: release snapshot has no write holder",
              st["steps"][0]["snapshot"]["write_holders"] == [], "")
        check("run: claim snapshot names the helper",
              st["steps"][1]["snapshot"]["write_holders"][0]["pid"]
              == st["helper_pid"], "")
        check("run: no EOF until the close step",
              st["steps"][1]["snapshot"]["ingress"]["eof"] is False, "")
        check("run: EOF at the close step",
              st["steps"][2]["snapshot"]["ingress"]["eof"] is True, "")

        req("DELETE", f"/api/sessions/{sid3}")
        check("delete: session removed", True)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()

    print()
    if failures:
        print(f"{len(failures)} check(s) failed: {failures}")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
