#!/usr/bin/env python3
"""Lifecycle / two-tab race tests for the pipe inspector.

A second browser tab can create a new experiment while the first tab still
has a step request in flight (release / run / claim).  These tests drive the
service through exactly that race and assert that, once the new experiment
reports ready:

  * the old report_writer process has exited and been reaped;
  * both ends of the old pipe -- including a write end still queued ("in
    flight") on the hand-off socket -- are released system-wide;
  * the service keeps no stray pipe descriptor (only the live helper's
    stdout pipe remains);
  * any request carrying an old session id is refused with an explicit
    "the original experiment has ended" message and can neither start a
    report_writer nor open a pipe;
  * the new experiment still runs release / claim / close to completion.

The existing API paths and response fields are used throughout.
"""
import json
import os
import random
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAMPLE = os.path.join(ROOT, "sample")
APP = os.path.join(ROOT, "web", "app.py")
PORT = int(os.environ.get("TEST_PORT", "8137"))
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
    try:
        with urllib.request.urlopen(r, timeout=15) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        try:
            payload = json.loads(exc.read())
        except ValueError:
            payload = {}
        return exc.code, payload


def wait_ready():
    for _ in range(60):
        try:
            req("GET", "/api/health")
            return
        except Exception:
            time.sleep(0.1)
    raise SystemExit("web service did not come up")


def service_pipes(pid):
    out = {}
    for fd in os.listdir(f"/proc/{pid}/fd"):
        try:
            link = os.readlink(f"/proc/{pid}/fd/{fd}")
        except OSError:
            continue
        if link.startswith("pipe:["):
            out[fd] = link
    return out


def holders_of(inode):
    """Every (pid, fd) holding either end of this pipe, anywhere in /proc."""
    target = f"pipe:[{inode}]"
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
                if link == target:
                    found.append((int(p), int(fd)))
        except OSError:
            continue
    return found


def count_named(comm_name):
    total = 0
    zombies = 0
    for p in os.listdir("/proc"):
        if not p.isdigit():
            continue
        try:
            with open(f"/proc/{p}/comm") as fh:
                if fh.read().strip() != comm_name:
                    continue
            total += 1
            with open(f"/proc/{p}/stat") as fh:
                if fh.read().split()[2] == "Z":
                    zombies += 1
        except OSError:
            continue
    return total, zombies


def main():
    subprocess.run(["make", "-s", "all"], cwd=SAMPLE, check=True)
    proc = subprocess.Popen(
        [sys.executable, APP], env=dict(os.environ, PORT=str(PORT)),
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        wait_ready()
        _, created = req("POST", "/api/sessions", {})
        check("initial experiment created", created["session"]["id"] != "")

        # ------------------------------------------------------------- race
        retired_inodes = set()
        stale_codes = []
        for i in range(24):
            _, created = req("POST", "/api/sessions", {})
            sid_a = created["session"]["id"]
            result = {}

            def stale():
                if i % 3 == 0:
                    result["op"] = req(
                        "POST", f"/api/sessions/{sid_a}/steps/release")
                elif i % 3 == 1:
                    result["op"] = req(
                        "POST", f"/api/sessions/{sid_a}/run", {"delay": 0.2})
                else:
                    result["op"] = req(
                        "POST", f"/api/sessions/{sid_a}/steps/claim")

            t = threading.Thread(target=stale)
            t.start()
            time.sleep(random.uniform(0.0, 0.06))
            _, created_b = req("POST", "/api/sessions", {})
            t.join()
            sid_b = created_b["session"]["id"]
            code, payload = result["op"]
            stale_codes.append(code)

            for _, pl in (result["op"],):
                snap = (pl.get("session") or {}).get("snapshot") or {}
                if snap.get("pipe_inode") is not None:
                    retired_inodes.add(snap["pipe_inode"])

            # A stale mutating request is either fully done before teardown
            # (200), rejected by a live session's ordering guard (409), or
            # rejected as an ended-session conflict (409); never a 500 / 404
            # and never an opaque low-level failure.
            check(f"iter{i}: stale request outcome is 200 or 409",
                  code in (200, 409), str(code))
            if code == 409:
                # An "experiment ended" message when the id is retired, or a
                # normal ordering guard on the still-live session.
                err = payload.get("error", "")
                check(f"iter{i}: conflict is an ordering or ended message",
                      "已结束" in err or "must run first" in err
                      or "already ran" in err, err)

            # Only the live helper's stdout pipe may remain in the service.
            live_helper = created_b["session"]["helper_pid"]
            try:
                helper_stdout = os.readlink(f"/proc/{live_helper}/fd/1")
            except OSError:
                helper_stdout = None
            current = set(service_pipes(proc.pid).values())
            check(f"iter{i}: service holds only the live helper pipe",
                  current == {helper_stdout}, str(sorted(current)))

            # Both ends of every pipe the retired session created are gone.
            for ino in retired_inodes:
                check(f"iter{i}: old pipe:[{ino}] fully released",
                      not holders_of(ino), str(holders_of(ino)))
            retired_inodes.clear()

            writers, w_zombies = count_named("report_writer")
            helpers, _ = count_named("fd_helper")
            check(f"iter{i}: no report_writer left (exited and reaped)",
                  writers == 0 and w_zombies == 0,
                  f"alive={writers} zombies={w_zombies}")
            check(f"iter{i}: exactly the new helper remains",
                  helpers == 1, str(helpers))
            check(f"iter{i}: newest session is the live one",
                  sid_b != sid_a)

        # ------------------------------------------------- deterministic
        # After replacement, requests on the dead id are always refused and
        # can never start a process or open a pipe.
        _, c1 = req("POST", "/api/sessions", {})
        old = c1["session"]["id"]
        _, c2 = req("POST", "/api/sessions", {})
        new = c2["session"]["id"]

        code, payload = req("POST", f"/api/sessions/{old}/steps/release")
        check("late release on retired id -> 409 ended",
              code == 409 and "已结束" in payload.get("error", ""),
              f"{code} {payload.get('error')}")
        code, payload = req("POST", f"/api/sessions/{old}/run", {})
        check("late run on retired id -> 409 ended",
              code == 409 and "已结束" in payload.get("error", ""),
              f"{code} {payload.get('error')}")
        code, payload = req("GET", f"/api/sessions/{old}")
        check("late GET on retired id -> 404 ended message",
              code == 404 and "已结束" in payload.get("error", ""),
              f"{code} {payload.get('error')}")

        writers, _ = count_named("report_writer")
        check("refused requests started no sample process", writers == 0,
              str(writers))

        # Deleting an already-ended session is idempotent, still same field.
        code, payload = req("DELETE", f"/api/sessions/{old}")
        check("delete of ended session idempotent",
              code == 200 and payload.get("deleted") is True, str(payload))

        # The new experiment must still work end-to-end on the same API.
        for step in ("release", "claim", "close"):
            sc, pl = req("POST", f"/api/sessions/{new}/steps/{step}")
            check(f"new session {step} succeeds", sc == 200, str(pl.get("error")))
        _, st = req("GET", f"/api/sessions/{new}")
        session = st["session"]
        check("new session completes with EOF",
              session["overall"] == "complete" and session["eof"] is True,
              str(session["overall"]))
        check("new session measured body intact",
              session["body"] == "B07 OK\n", repr(session["body"]))

        # DELETE then any late step on the deleted id is refused as ended.
        req("DELETE", f"/api/sessions/{new}")
        code, payload = req("POST", f"/api/sessions/{new}/steps/close")
        check("step after delete -> 409 ended",
              code == 409 and "已结束" in payload.get("error", ""),
              f"{code} {payload.get('error')}")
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
    print("all lifecycle/race checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
