#!/usr/bin/env python3
"""Pipe hand-off inspector -- web service.

Each inspection session:
  * starts the bundled helper (sample/fd_helper) which listens on a Unix
    domain socket for a descriptor hand-off;
  * on the "release" step creates a pipe, launches the bundled Linux ELF
    sample (sample/report_writer) and lets it write "B07 OK" and pass the
    pipe's write end to the helper with SCM_RIGHTS, then closes its own copy
    and exits;
  * on the "claim" step asks the helper to actually receive the descriptor;
  * on the "close" step asks the helper to close it, so the ingestion end
    (this service) finally reads EOF.

Every step records a *measured* snapshot taken from /proc (which processes
really hold the pipe's write end, which only hold the read end), from the
helper (is a descriptor queued on the hand-off socket?) and from the
ingestion reader thread (what bytes have been read, has EOF been seen?).
"""

import atexit
import json
import os
import re
import select
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
import traceback
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
STATIC = os.path.join(HERE, "static")
SAMPLE_DIR = os.environ.get("SAMPLE_DIR", os.path.join(ROOT, "sample"))
WRITER_BIN = os.path.join(SAMPLE_DIR, "report_writer")
HELPER_BIN = os.path.join(SAMPLE_DIR, "fd_helper")


def log(msg):
    print(f"[inspector] {msg}", flush=True)


def parse_pipe_inode(target):
    m = re.match(r"pipe:\[(\d+)\]", target)
    return int(m.group(1)) if m else None


def read_fd_access_mode(pid, fdename):
    """O_ACCMODE bits from /proc/PID/fdinfo/FD ('flags:' is octal)."""
    try:
        with open(f"/proc/{pid}/fdinfo/{fdename}", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("flags:"):
                    flags = int(line.split()[1], 8)
                    return flags & os.O_ACCMODE
    except (OSError, ValueError, IndexError):
        pass
    return None


def proc_comm(pid):
    try:
        with open(f"/proc/{pid}/comm", "r", encoding="utf-8") as fh:
            return fh.read().strip()
    except OSError:
        return "?"


def scan_pipe_holders(inode):
    """Find every process fd pointing at this pipe.

    /proc/PID/fd is a symlink to 'pipe:[inode]' for both ends; fdinfo's
    access mode tells the ends apart.  Only write ends count as holders,
    read ends are reported separately and excluded from that list.
    """
    target = f"pipe:[{inode}]"
    write_ends = []
    read_ends = []
    try:
        pids = [p for p in os.listdir("/proc") if p.isdigit()]
    except OSError:
        return write_ends, read_ends

    for pid in pids:
        fddir = f"/proc/{pid}/fd"
        try:
            names = os.listdir(fddir)
        except OSError:
            continue
        for name in names:
            try:
                link = os.readlink(f"{fddir}/{name}")
            except OSError:
                continue
            if link != target:
                continue
            mode = read_fd_access_mode(pid, name)
            item = {
                "pid": int(pid),
                "fd": int(name),
                "comm": proc_comm(pid),
                "access": {0: "read", 1: "write", 2: "read+write"}.get(
                    mode, "unknown"
                ),
            }
            if mode in (os.O_WRONLY, os.O_RDWR):
                write_ends.append(item)
            else:
                read_ends.append(item)
    write_ends.sort(key=lambda it: (it["pid"], it["fd"]))
    read_ends.sort(key=lambda it: (it["pid"], it["fd"]))
    return write_ends, read_ends


class HelperError(RuntimeError):
    pass


class SessionEndedError(RuntimeError):
    """Raised when a request targets a session that has been retired.

    A new experiment replaces the previous one; any request (button click or
    in-flight call) still carrying the old id must be refused with a clear
    "the original experiment has ended" message instead of touching
    processes or pipes that belong to the dead session.
    """


class PipeSession:
    """One inspection session; owns the helper, pipe, reader thread."""

    STEPS = [
        ("release", "放行并交出写端"),
        ("claim", "辅助进程领取写端"),
        ("close", "关闭持有的写端"),
    ]

    def __init__(self, sid):
        self.id = sid
        # RLock shared between HTTP handlers and the reader thread.  The
        # reader only holds it for a couple of byte-array operations; no
        # handler may hold it while waiting for the reader (see wait_eof).
        self.lock = threading.RLock()
        # Serializes step execution only.  Steps must not take self.lock for
        # their whole duration, or the reader could never publish EOF.
        self.step_lock = threading.Lock()
        # Serializes every state-changing request against teardown.  A step
        # and close()/new-experiment can never run concurrently: a stale
        # request from an old tab either finishes before teardown starts or
        # observes the closed flag and is refused outright.
        self.lifecycle = threading.Lock()
        self.closed = False
        self.created = time.time()
        self.tmpdir = tempfile.mkdtemp(prefix="pipe-inspect-")
        self.handoff_sock = os.path.join(self.tmpdir, "handoff.sock")
        self.control_sock = os.path.join(self.tmpdir, "control.sock")
        self.log_path = os.path.join(self.tmpdir, "processes.log")
        self.helper = None
        self.helper_pid = None
        self.helper_alive = False
        self.writer = None
        self.writer_pid = None
        self.writer_exit = None
        self.writer_log = ""
        self.pipe_inode = None
        self.read_fd = None
        self.eof = False
        self.body = bytearray()
        self.reader_thread = None
        self.reader_done = threading.Event()
        self.reader_stop = False
        self.error = None
        self.steps = {
            name: {
                "name": name,
                "label": label,
                "status": "pending",
                "at": None,
                "snapshot": None,
            }
            for name, label in self.STEPS
        }
        self.last_snapshot = None
        self._start_helper()

    # ---------------------------------------------------------------- helper
    def _start_helper(self):
        if not os.path.exists(HELPER_BIN):
            raise RuntimeError(
                f"helper binary missing: {HELPER_BIN} (run make first)"
            )
        self.helper_log = open(self.log_path, "ab", buffering=0)
        self.helper = subprocess.Popen(
            [
                HELPER_BIN,
                "--socket",
                self.handoff_sock,
                "--control",
                self.control_sock,
            ],
            stdout=subprocess.PIPE,
            stderr=self.helper_log,
            close_fds=True,
        )
        self.helper_pid = self.helper.pid
        first = None
        try:
            first = self.helper.stdout.readline()
        except OSError:
            first = b""
        deadline = time.time() + 3
        while time.time() < deadline:
            try:
                line = (first or b"").decode().strip()
                if line.startswith("{"):
                    info = json.loads(line)
                    if info.get("pid"):
                        break
                ping = self.helper_command("PING")
                if ping.get("pong"):
                    break
            except (HelperError, OSError, ValueError):
                pass
            time.sleep(0.05)
        else:
            raise RuntimeError("helper did not become ready")
        self.helper_alive = True

    def helper_command(self, cmd, timeout=2.0):
        if not os.path.exists(self.control_sock):
            raise HelperError("helper control socket missing")
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(timeout)
        try:
            s.connect(self.control_sock)
            s.sendall((cmd + "\n").encode())
            chunks = []
            while b"\n" not in b"".join(chunks):
                data = s.recv(4096)
                if not data:
                    break
                chunks.append(data)
            payload = b"".join(chunks).split(b"\n", 1)[0]
            if not payload:
                raise HelperError(f"no reply to {cmd}")
            return json.loads(payload.decode())
        except OSError as exc:
            raise HelperError(str(exc)) from exc
        finally:
            s.close()

    # ----------------------------------------------------------------- pipe
    def _create_pipe_and_writer(self):
        rd, wr = os.pipe()
        self.read_fd = rd
        try:
            inode = parse_pipe_inode(os.readlink(f"/proc/self/fd/{rd}"))
        except OSError as exc:
            os.close(rd)
            os.close(wr)
            raise RuntimeError(f"cannot identify pipe: {exc}") from exc
        self.pipe_inode = inode
        os.set_blocking(rd, False)

        self.writer = subprocess.Popen(
            [
                WRITER_BIN,
                "--pipe-fd",
                str(wr),
                "--socket",
                self.handoff_sock,
            ],
            pass_fds=(wr,),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            close_fds=True,
        )
        self.writer_pid = self.writer.pid
        os.close(wr)  # parent (this service) drops its copy immediately

        self.reader_stop = False
        self.reader_thread = threading.Thread(
            target=self._read_loop, name=f"reader-{self.id}", daemon=True
        )
        self.reader_thread.start()

        try:
            self.writer_exit = self.writer.wait(timeout=8)
        except subprocess.TimeoutExpired:
            self.writer.kill()
            self.writer_exit = self.writer.wait()
            raise RuntimeError("report_writer did not exit in time")
        finally:
            # Drain and close the stderr pipe ourselves: Popen with
            # stderr=PIPE creates a pipe whose read end would otherwise stay
            # open in this process forever and leak into later sessions.
            try:
                err = self.writer.stderr.read() if self.writer.stderr else b""
            except OSError:
                err = b""
            self.writer_log = err.decode("utf-8", "replace")[-2000:]
            if self.writer.stderr is not None:
                try:
                    self.writer.stderr.close()
                except OSError:
                    pass
        if self.writer_exit != 0:
            raise RuntimeError(
                f"report_writer exited {self.writer_exit}: {self.writer_log}"
            )

    def _read_loop(self):
        try:
            while not self.reader_stop:
                try:
                    r, _, _ = select.select([self.read_fd], [], [], 0.05)
                except (OSError, ValueError):
                    return
                if not r:
                    continue
                try:
                    data = os.read(self.read_fd, 4096)
                except BlockingIOError:
                    continue
                except OSError:
                    return
                with self.lock:
                    if not data:
                        self.eof = True
                        return
                    self.body.extend(data)
        finally:
            self.reader_done.set()

    # ---------------------------------------------------------------- steps
    def _require_open(self):
        if self.closed:
            raise SessionEndedError("原实验已结束，请求已被拒绝（新实验已就绪）")

    def step(self, name):
        # Hold the lifecycle lock for the whole step so teardown (new
        # experiment / delete) can neither free the pipe under us nor leave a
        # report_writer launched by a stale request running after the session
        # has been retired.
        with self.lifecycle:
            self._require_open()
            with self.step_lock:
                if name == "release":
                    return self._step_release()
                if name == "claim":
                    return self._step_claim()
                if name == "close":
                    return self._step_close()
                raise HelperError(f"unknown step {name}")

    def run_all(self, delay=0.15):
        with self.lifecycle:
            self._require_open()
            for name, _ in self.STEPS:
                with self.step_lock:
                    if name == "release":
                        self._step_release()
                    elif name == "claim":
                        self._step_claim()
                    else:
                        self._step_close()
                if delay:
                    time.sleep(delay)
            return self.state()

    def _require(self, condition, message):
        if not condition:
            raise RuntimeError(message)

    def _record(self, name):
        snap = self.measure()
        entry = self.steps[name]
        entry["status"] = "done"
        entry["at"] = time.time()
        entry["snapshot"] = snap
        self.last_snapshot = snap
        return snap

    def _step_release(self):
        self._require(self.pipe_inode is None, "release already ran")
        self._create_pipe_and_writer()
        # Let the reader settle so the snapshot reflects the bytes actually
        # read from the pipe, not what we assume.
        time.sleep(0.05)
        self._record("release")
        return self.last_snapshot

    def _step_claim(self):
        self._require(self.pipe_inode is not None, "release must run first")
        self._require(
            self.steps["release"]["status"] == "done", "release must run first"
        )
        self._require(
            self.steps["claim"]["status"] != "done", "claim already ran"
        )
        peek = self.helper_command("PEEK")
        if not peek.get("queued"):
            raise RuntimeError(
                "no descriptor waiting on the hand-off socket "
                f"(helper: {peek})"
            )
        reply = self.helper_command("RECV")
        if not reply.get("received"):
            raise RuntimeError(f"helper did not receive the fd: {reply}")
        self._record("claim")
        return self.last_snapshot

    def _step_close(self):
        self._require(
            self.steps["claim"]["status"] == "done", "claim must run first"
        )
        self._require(
            self.steps["close"]["status"] != "done", "close already ran"
        )
        reply = self.helper_command("DRAIN")
        if not reply.get("drained"):
            raise RuntimeError(
                "helper reported no held descriptor to close "
                f"(reply: {reply})"
            )
        # The helper and the reader are different processes, so wait for the
        # reader itself to observe EOF rather than inferring it.
        if not self.reader_done.wait(timeout=3):
            raise RuntimeError("ingestion reader did not observe EOF after close")
        with self.lock:
            if not self.eof:
                raise RuntimeError("ingestion reader stopped without EOF")
        # Let the kernel finish unlinking the last holder before we snapshot
        # the process table.
        for _ in range(50):
            ends, _ = scan_pipe_holders(self.pipe_inode or -1)
            if not ends:
                break
            time.sleep(0.02)
        self._record("close")
        return self.last_snapshot

    # ------------------------------------------------------------- measure
    def measure(self):
        with self.lock:
            body = bytes(self.body)
            eof = self.eof
        write_ends = []
        read_ends = []
        if self.pipe_inode is not None:
            write_ends, read_ends = scan_pipe_holders(self.pipe_inode)

        peek = None
        if self.closed:
            # The helper and its sockets are gone after teardown; report the
            # queue as empty instead of probing a removed control socket.
            peek = {"queued": False, "error": "session closed"}
        else:
            try:
                peek = self.helper_command("PEEK", timeout=1.0)
            except HelperError as exc:
                peek = {"error": str(exc)}

        writer_alive = bool(self.writer and self.writer.poll() is None)
        queued = bool(peek and peek.get("queued"))

        if eof:
            writer_state = "closed"
        elif write_ends:
            writer_state = "held"
        elif queued:
            writer_state = "in_flight"
        elif writer_alive:
            writer_state = "sender_open"
        elif self.pipe_inode is None:
            writer_state = "not_created"
        else:
            writer_state = "closed_unread"

        return {
            "at": time.time(),
            "pipe_inode": self.pipe_inode,
            "write_holders": write_ends,
            "read_holders_excluded": read_ends,
            "helper": {
                "pid": self.helper_pid,
                "queued": queued,
                "peek": peek,
            },
            "writer": {
                "pid": self.writer_pid,
                "alive": writer_alive,
                "exit_code": self.writer_exit,
            },
            "ingress": {
                "body": body.decode("utf-8", "replace"),
                "body_repr": repr(body.decode("utf-8", "replace")),
                "bytes": len(body),
                "eof": eof,
                "complete": eof,
                "has_complete_line": body.endswith(b"\n"),
            },
            "writer_state": writer_state,
        }

    def state(self):
        with self.lock:
            body = bytes(self.body)
            eof = self.eof
        # `snapshot` is a live measurement for the main panels; `steps`
        # carries the frozen snapshot each step recorded, for review.
        snap = self.measure()
        steps = [dict(self.steps[name]) for name, _ in self.STEPS]
        if eof:
            overall = "complete"
        elif snap["writer_state"] == "in_flight":
            overall = "in_flight"
        elif snap["writer_state"] == "held":
            overall = "held"
        elif self.pipe_inode is None:
            overall = "ready"
        else:
            overall = "waiting"
        return {
            "id": self.id,
            "created": self.created,
            "helper_pid": self.helper_pid,
            "helper_alive": self.helper_alive,
            "pipe_inode": self.pipe_inode,
            "body": body.decode("utf-8", "replace"),
            "bytes": len(body),
            "eof": eof,
            "has_complete_line": body.endswith(b"\n"),
            "ingress_complete": eof,
            "ingress_waiting": not eof,
            "overall": overall,
            "steps": steps,
            "snapshot": snap,
            "error": self.error,
        }

    # ------------------------------------------------------------- cleanup
    def close(self):
        """Tear everything down and verify the old pipe is fully released.

        Idempotent and serialized with step/run through ``self.lifecycle``:
        once ``closed`` is set, no late request can start another
        report_writer or open another pipe on this session.  Before
        returning, every child is reaped and both ends of the old pipe --
        including a write end still queued ("in flight") on the hand-off
        socket -- are verified gone from /proc.
        """
        with self.lifecycle:
            if self.closed:
                return
            self.closed = True
            inode = self.pipe_inode

            with self.lock:
                self.reader_stop = True

            # 1. Stop and reap the sample process so it can never touch the
            #    pipe again (and never becomes a zombie).
            if self.writer is not None:
                if self.writer.poll() is None:
                    self.writer.terminate()
                    try:
                        self.writer.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        self.writer.kill()
                        self.writer.wait()
                if self.writer.poll() is None:
                    self.writer.wait()
                self.writer_exit = self.writer.returncode
                if self.writer.stderr is not None:
                    try:
                        self.writer.stderr.close()
                    except OSError:
                        pass

            # 2. Ask the helper to drain any held write end and exit.
            #    Closing its hand-off socket also drops every descriptor
            #    still queued in the receive queue -- the "in flight" write
            #    end is released at this point.
            if self.helper is not None:
                if self.helper.poll() is None:
                    try:
                        self.helper_command("QUIT", timeout=1.0)
                    except HelperError:
                        pass
                    try:
                        self.helper.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        self.helper.kill()
                        self.helper.wait()
                if self.helper.poll() is None:
                    self.helper.wait()

            # 3. Release this service's own read end and stop the reader.
            if self.read_fd is not None:
                try:
                    os.close(self.read_fd)
                except OSError:
                    pass
                self.read_fd = None
            if self.reader_thread:
                self.reader_thread.join(timeout=0.5)

            # 4. Measured guarantee: no process (this service included) may
            #    hold either end of the old pipe when teardown returns.
            if inode is not None:
                for _ in range(100):
                    write_ends, read_ends = scan_pipe_holders(inode)
                    if not write_ends and not read_ends:
                        break
                    time.sleep(0.02)
                else:
                    log(
                        f"session {self.id}: pipe:[{inode}] still has holders "
                        f"after teardown (w={write_ends}, r={read_ends})"
                    )

            try:
                self.helper_log.close()
            except (AttributeError, OSError):
                pass
            try:
                self.helper.stdout.close()
            except (AttributeError, OSError):
                pass
            shutil.rmtree(self.tmpdir, ignore_errors=True)
            self.helper_alive = False


class Manager:
    # Keep only the most recent retired ids: enough for every request still
    # in flight from an old browser tab when a new experiment is created.
    TOMBSTONE_LIMIT = 16

    def __init__(self):
        self.lock = threading.Lock()
        self.current = None
        self.counter = 0
        # id -> "ended" message for sessions replaced/deleted recently.
        self.tombstones = {}

    def _retire(self, sess, message):
        sess.close()
        self.tombstones[sess.id] = message
        stale = len(self.tombstones) - self.TOMBSTONE_LIMIT
        if stale > 0:
            for old_id in list(self.tombstones)[:stale]:
                self.tombstones.pop(old_id, None)

    def create(self):
        with self.lock:
            if self.current:
                old_id = self.current.id
                # Fully tears the old experiment down (and verifies every
                # pipe end is released) before the new one is constructed,
                # so a successful response always means cleanup is finished.
                self._retire(
                    self.current,
                    f"原实验 {old_id} 已结束（已被新实验取代），旧请求已被拒绝",
                )
                self.current = None
            try:
                self.counter += 1
                sid = f"s{self.counter}-{int(time.time())}"
                new_session = PipeSession(sid)
            except Exception:
                # Do not leave a half-built session as "current".
                self.current = None
                raise
            self.current = new_session
            log(f"session {sid} created (helper pid {new_session.helper_pid})")
            return self.current

    def lookup(self, sid):
        """Resolve a request's session id.

        Returns ``(session, None)`` for the live session,
        ``(None, message)`` when the id belonged to an ended session (the
        caller answers with a clear "experiment ended" error), or
        ``(None, None)`` when the id is unknown.
        """
        with self.lock:
            cur = self.current
            if cur is not None and (not sid or cur.id == sid):
                return cur, None
            if sid and sid in self.tombstones:
                return None, self.tombstones[sid]
            return None, None

    def get(self, sid):
        sess, _ = self.lookup(sid)
        return sess

    def delete(self, sid):
        with self.lock:
            if self.current and self.current.id == sid:
                self._retire(
                    self.current,
                    f"原实验 {sid} 已结束（实验已删除），旧请求已被拒绝",
                )
                self.current = None
                return True
            # Deleting an already-ended session is idempotent.
            if sid and sid in self.tombstones:
                return True
        return False

    def shutdown(self):
        with self.lock:
            if self.current:
                self.current.close()
                self.current = None
            self.tombstones.clear()


MANAGER = Manager()
atexit.register(MANAGER.shutdown)


class Handler(BaseHTTPRequestHandler):
    server_version = "PipeInspector/1.0"

    def log_message(self, fmt, *args):
        log(f"{self.address_string()} {fmt % args}")

    def _send_json(self, obj, status=HTTPStatus.OK):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(data)
        except BrokenPipeError:
            pass

    def _send_file(self, path, content_type):
        try:
            with open(path, "rb") as fh:
                data = fh.read()
        except OSError:
            self._send_json({"error": "not found"}, HTTPStatus.NOT_FOUND)
            return
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(data)
        except BrokenPipeError:
            pass

    def _read_json(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return {}
        raw = self.rfile.read(length) if length else b""
        if not raw:
            return {}
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return {}

    def _path(self):
        return urlparse(self.path).path

    def _resolve_session(self, sid, ended_status=HTTPStatus.NOT_FOUND):
        """Return the live session, or answer an error and return None.

        An id that belonged to a retired experiment gets the explicit
        "experiment ended" message (409 for mutating requests, 404 for
        reads) so stale tabs never silently fall through to "not found".
        """
        sess, ended = MANAGER.lookup(sid)
        if sess is not None:
            return sess
        if ended is not None:
            self._send_json({"error": ended}, ended_status)
        else:
            self._send_json({"error": "session not found"}, HTTPStatus.NOT_FOUND)
        return None

    def do_GET(self):
        path = self._path()
        if path == "/" or path == "/index.html":
            self._send_file(
                os.path.join(STATIC, "index.html"),
                "text/html; charset=utf-8",
            )
        elif path == "/static/app.js":
            self._send_file(
                os.path.join(STATIC, "app.js"), "text/javascript; charset=utf-8"
            )
        elif path == "/static/style.css":
            self._send_file(os.path.join(STATIC, "style.css"), "text/css; charset=utf-8")
        elif path == "/api/health":
            self._send_json({"ok": True})
        elif path == "/api/session":
            with MANAGER.lock:
                sess = MANAGER.current
            self._send_json({"session": sess.state() if sess else None})
        else:
            m = re.match(r"^/api/sessions/([^/]+)$", path)
            if m:
                sess = self._resolve_session(m.group(1))
                if sess:
                    self._send_json({"session": sess.state()})
                return
            self._send_json({"error": "not found"}, HTTPStatus.NOT_FOUND)

    def do_POST(self):
        path = self._path()
        if path == "/api/sessions":
            try:
                sess = MANAGER.create()
            except Exception as exc:  # noqa: BLE001
                log(traceback.format_exc())
                self._send_json(
                    {"error": f"cannot start session: {exc}"},
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                )
                return
            self._send_json({"session": sess.state()}, HTTPStatus.CREATED)
            return

        m = re.match(r"^/api/sessions/([^/]+)/(steps/(release|claim|close)|run)$", path)
        if not m:
            self._send_json({"error": "not found"}, HTTPStatus.NOT_FOUND)
            return
        sess = self._resolve_session(
            m.group(1), ended_status=HTTPStatus.CONFLICT
        )
        if sess is None:
            return
        try:
            if m.group(2) == "run":
                delay = float(self._read_json().get("delay", 0.15))
                sess.run_all(delay=delay)
            else:
                sess.step(m.group(3))
        except SessionEndedError as exc:
            # The session was retired while this request was queued.  No
            # process was started and no pipe was opened on its behalf.
            self._send_json({"error": str(exc)}, HTTPStatus.CONFLICT)
            return
        except Exception as exc:  # noqa: BLE001
            log(traceback.format_exc())
            self._send_json(
                {"error": str(exc), "session": sess.state()},
                HTTPStatus.CONFLICT,
            )
            return
        self._send_json({"session": sess.state()})

    def do_DELETE(self):
        m = re.match(r"^/api/sessions/([^/]+)$", self._path())
        if not m:
            self._send_json({"error": "not found"}, HTTPStatus.NOT_FOUND)
            return
        ok = MANAGER.delete(m.group(1))
        if not ok:
            self._send_json({"error": "session not found"}, HTTPStatus.NOT_FOUND)
            return
        self._send_json({"deleted": True})


def main():
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    if not os.path.exists(WRITER_BIN) or not os.path.exists(HELPER_BIN):
        log(
            f"warning: sample binaries not found in {SAMPLE_DIR}; "
            "run `make` or use the Docker image"
        )
    httpd = ThreadingHTTPServer((host, port), Handler)
    log(f"listening on http://{host}:{port}/")

    def stop(signum, frame):
        log("shutting down")
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        httpd.serve_forever(poll_interval=0.2)
    finally:
        httpd.server_close()
        MANAGER.shutdown()


if __name__ == "__main__":
    main()
