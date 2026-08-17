"""
Supervises the BLE worker subprocess (ble_worker.py) and proxies BLE API
calls to it over a local-only (127.0.0.1) HTTP port.

Why a subprocess at all
------------------------
bleak's BlueZ/D-Bus backend accumulates unrecoverable stale internal
state after a disconnect() + connect() cycle to the same address: the
*next* connect() reliably fails with org.bluez.Error.InProgress.
Confirmed (2026-08-17), by direct testing against real hardware:
  - NOT a BlueZ/adapter-level problem -- power-cycling the adapter
    (`bluetoothctl power off` / `power on`) alone, without touching this
    process, does not clear it.
  - NOT fixable via BlueZ's own device cache either -- explicitly
    removing the device (`bluetoothctl remove <addr>`) before
    reconnecting does not clear it.
  - NOT a timing issue -- waiting up to ~18s of retries does not clear
    it.
  - NOT scoped to the asyncio event loop -- tearing down and recreating
    just the loop does not clear it.
The only thing that reliably clears it is a fresh OS process.

Restarting the WHOLE portal process to get that fresh process would also
bounce every other slot's serial/JTAG proxy -- unacceptable, since BLE
trouble on one slot has nothing to do with the others. So BLE is
isolated into this small, otherwise-empty subprocess instead: recycling
it costs on the order of a few hundred ms (see ble_worker.py) and
touches nothing else in the portal.

To avoid that cost ever being visible on the request path at all, the
worker is proactively recycled in the BACKGROUND immediately after every
disconnect() -- pre-empting the wedge before it has a chance to occur,
rather than detecting and recovering from it after a caller already saw
a failure.

Concurrency note (important, and the source of a real bug during
development): every spawn/respawn is done with _proc_lock held for the
FULL duration of "start process, then wait until it actually answers
/ping" -- never just "start the process". A caller that arrives while a
respawn is already in flight blocks on the lock and then re-checks
readiness, rather than ever being allowed to observe a Popen object that
exists but isn't listening yet. The first version of this file released
the lock right after Popen() and let each thread wait for readiness
independently, which let a request thread and the background recycle
thread race: the request thread would see "a _proc object exists" and
skip its own readiness wait, hit the not-yet-listening port, treat that
as a dead worker, and kick off ANOTHER respawn -- multiple threads all
doing this could cascade into repeated kill-and-restart cycles, which is
strictly worse than the bug this module exists to fix. Holding the lock
across the whole spawn+ready-wait sequence makes that impossible: only
one spawn can ever be in flight at a time, and every other caller simply
waits for it.
"""

import http.client
import json
import os
import subprocess
import sys
import threading
import time

_PORT = 8099
_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ble_worker.py")
_READY_TIMEOUT_S = 5.0

_proc_lock = threading.Lock()
_proc: "subprocess.Popen | None" = None


def _ping_once(timeout=0.3) -> bool:
    try:
        conn = http.client.HTTPConnection("127.0.0.1", _PORT, timeout=timeout)
        conn.request("GET", "/ping")
        resp = conn.getresponse()
        resp.read()
        conn.close()
        return resp.status == 200
    except Exception:
        return False


def _wait_ready(timeout=_READY_TIMEOUT_S) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _ping_once():
            return True
        time.sleep(0.02)
    return False


def _kill(proc: "subprocess.Popen"):
    try:
        proc.terminate()
        proc.wait(timeout=1.0)
    except Exception:
        try:
            proc.kill()
            proc.wait(timeout=1.0)
        except Exception:
            pass


def _ensure_ready_locked() -> bool:
    """Must be called with _proc_lock held. Ensures a worker is running
    AND answering /ping before returning -- never returns while a spawn
    is only partially complete."""
    global _proc

    if _proc is not None and _proc.poll() is None and _ping_once():
        return True  # already up and genuinely answering

    if _proc is not None and _proc.poll() is None:
        # Process object exists but isn't answering -- e.g. still
        # starting, or wedged without having exited. Give it its full
        # readiness window before giving up on it.
        if _wait_ready():
            return True
        _kill(_proc)

    _proc = subprocess.Popen(
        [sys.executable, _SCRIPT, str(_PORT)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return _wait_ready()


def _spawn() -> bool:
    with _proc_lock:
        return _ensure_ready_locked()


def _respawn() -> bool:
    global _proc
    with _proc_lock:
        if _proc is not None:
            old, _proc = _proc, None
            _kill(old)
        return _ensure_ready_locked()


def _recycle_and_warm_up():
    """Respawn, then immediately do a short scan in the SAME fresh worker.

    Why: a bleak connect() by bare MAC address is slow (~10-15s, matching
    bleak's own internal discovery timeout) in a worker that has never
    seen that device before -- bleak/BlueZ has to actively discover it
    first. A long-lived process only looks fast because it stays "warm"
    from whatever it scanned earlier in its life. Since every recycle
    starts a brand-new, cold process, skipping this warm-up would make
    the very next real connect() pay that ~10-15s discovery cost EVERY
    time -- worse than the wedge this module exists to avoid. A short
    scan populates the fresh worker's BlueZ awareness of nearby devices
    (this one included) so the next connect() can go direct and fast.
    Done here, in the background, so it costs nothing on the request
    path in the common case where enough time passes between a
    disconnect() and the next connect() for this to finish first.
    """
    if not _respawn():
        return
    _call("POST", "/scan", {"timeout": 3}, timeout=8)


def _recycle_in_background():
    threading.Thread(target=_recycle_and_warm_up, daemon=True, name="ble-worker-recycle").start()


def _request(method: str, path: str, body: dict | None = None, timeout: float = 20.0):
    conn = http.client.HTTPConnection("127.0.0.1", _PORT, timeout=timeout)
    payload = json.dumps(body or {}).encode()
    conn.request(method, path, body=payload, headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    data = json.loads(resp.read())
    conn.close()
    return data


def _call(method: str, path: str, body: dict | None = None, timeout: float = 20.0, _retried=False):
    if not _spawn():
        if _retried:
            return {"ok": False, "error": "BLE worker failed to start"}
        return _call(method, path, body, timeout, _retried=True)
    try:
        return _request(method, path, body, timeout)
    except Exception as e:
        if _retried:
            return {"ok": False, "error": f"BLE worker unreachable: {e}"}
        # Worker died/wedged mid-request -- force a fresh one and retry
        # exactly once before giving up.
        _respawn()
        return _call(method, path, body, timeout, _retried=True)


# ---- Public API -- mirrors ble_controller.py's surface so portal.py's
# call sites don't need to change beyond the import line. ----

def available() -> bool:
    # Whether bleak is actually installed is the worker's problem to
    # surface per-call (ble_controller.available() inside the worker
    # already returns a clear "bleak not installed" error). Always
    # returning True here just means that error is reported one hop
    # later than before -- still reported, never silently dropped.
    return True


def scan(timeout: float = 0, name_filter: str = "") -> dict:
    return _call("POST", "/scan", {"timeout": timeout, "name_filter": name_filter}, timeout=max(timeout, 5) + 5)


def connect(address: str) -> dict:
    return _call("POST", "/connect", {"address": address}, timeout=20)


def disconnect() -> dict:
    result = _call("POST", "/disconnect", {}, timeout=15)
    _recycle_in_background()  # pre-empt the wedge before it can happen
    return result


def status() -> dict:
    return _call("GET", "/status", timeout=5)


def write(characteristic: str, data: bytes, response: bool = True) -> dict:
    return _call(
        "POST", "/write",
        {"characteristic": characteristic, "data": data.hex(), "response": response},
        timeout=15,
    )


def shutdown():
    global _proc
    with _proc_lock:
        if _proc is not None:
            _kill(_proc)
            _proc = None
