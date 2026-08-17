"""
BLE Proxy Controller — scan, connect, and write to BLE peripherals.

Uses bleak (async BLE library) with its own asyncio event loop running
in a background daemon thread.  All public functions are synchronous
and thread-safe.
"""

import asyncio
import threading
import time

try:
    from bleak import BleakClient, BleakScanner
except ImportError:
    BleakClient = None
    BleakScanner = None

_lock = threading.Lock()
_loop: asyncio.AbstractEventLoop | None = None
_loop_thread: threading.Thread | None = None

# Connection state
_client: "BleakClient | None" = None
_address: str | None = None
_name: str | None = None
_state: str = "idle"  # idle, scanning, connected

BLE_SCAN_TIMEOUT = float(__import__("os").environ.get("BLE_SCAN_TIMEOUT", "5.0"))


def _ensure_loop():
    """Start the asyncio event loop thread if not already running."""
    global _loop, _loop_thread
    if _loop is not None and _loop.is_running():
        return
    _loop = asyncio.new_event_loop()

    def _run():
        asyncio.set_event_loop(_loop)
        _loop.run_forever()

    _loop_thread = threading.Thread(target=_run, daemon=True, name="ble-loop")
    _loop_thread.start()


def _run_async(coro):
    """Run an async coroutine on the BLE event loop and return the result."""
    _ensure_loop()
    future = asyncio.run_coroutine_threadsafe(coro, _loop)
    return future.result(timeout=30)


def _reset_loop():
    """Tear down the BLE event loop thread so the next call gets a fresh one.

    Root cause this works around: after a disconnect(), BlueZ removes and
    later recreates the D-Bus Device1 object for a non-paired address.
    bleak's BlueZ/dbus-fast backend appears to cache D-Bus object state
    tied to the *event loop* it was created on, and that cache goes stale
    once the underlying Device1 object churns -- the next connect() then
    fails with org.bluez.Error.InProgress. Confirmed (2026-08-17) this is
    NOT a BlueZ/adapter-level problem (power-cycling the adapter alone,
    with the portal process left untouched, does not clear it) and NOT a
    timing issue (waiting up to ~18s of retries does not clear it either)
    -- only a fresh D-Bus connection does, and restarting the whole portal
    process was the only thing that reliably produced one. Recreating just
    the BLE event loop thread gets the same fresh-D-Bus-connection effect
    without bouncing the serial/JTAG/AP functionality the rest of the
    portal process also serves.
    """
    global _loop, _loop_thread
    if _loop is not None and _loop.is_running():
        _loop.call_soon_threadsafe(_loop.stop)
    _loop = None
    _loop_thread = None


def _on_disconnect(client):
    """Callback when BLE device disconnects unexpectedly."""
    global _client, _address, _name, _state
    with _lock:
        _client = None
        _address = None
        _name = None
        _state = "idle"


def available() -> bool:
    """Check if bleak is installed."""
    return BleakScanner is not None


def scan(timeout: float = 0, name_filter: str = "") -> dict:
    """Scan for BLE peripherals."""
    global _state
    if not available():
        return {"ok": False, "error": "bleak not installed — run: pip3 install bleak"}

    if timeout <= 0:
        timeout = BLE_SCAN_TIMEOUT

    with _lock:
        if _state == "scanning":
            return {"ok": False, "error": "scan already in progress"}
        _state = "scanning"

    try:
        async def _scan():
            devices = await BleakScanner.discover(timeout=timeout)
            return devices

        devices = _run_async(_scan())
        results = []
        for d in devices:
            if name_filter and (not d.name or name_filter not in d.name):
                continue
            results.append({
                "address": d.address,
                "name": d.name or "(unknown)",
                "rssi": d.rssi if hasattr(d, "rssi") else None,
            })
        results.sort(key=lambda x: x.get("rssi") or -999, reverse=True)
        return {"ok": True, "devices": results}
    except Exception as e:
        return {"ok": False, "error": str(e)}
    finally:
        with _lock:
            if _state == "scanning":
                _state = "idle"


def connect(address: str) -> dict:
    """Connect to a BLE peripheral by address."""
    global _client, _address, _name, _state
    if not available():
        return {"ok": False, "error": "bleak not installed — run: pip3 install bleak"}

    with _lock:
        if _state == "connected" and _address:
            return {"ok": False, "error": f"already connected to {_address}"}

    try:
        async def _connect():
            client = BleakClient(address, disconnected_callback=_on_disconnect)
            await client.connect()
            services = []
            for svc in client.services:
                chars = []
                for ch in svc.characteristics:
                    props = [p.lower() for p in ch.properties]
                    chars.append({"uuid": str(ch.uuid), "properties": props})
                services.append({"uuid": str(svc.uuid), "characteristics": chars})
            return client, services

        client, services = _run_async(_connect())

        with _lock:
            _client = client
            _address = address
            _name = client.services and str(address)  # bleak doesn't always expose name
            _state = "connected"

        return {
            "ok": True,
            "address": address,
            "name": _name or address,
            "services": services,
        }
    except Exception as e:
        err_text = str(e)
        if "InProgress" in err_text or "already in progress" in err_text:
            # Known unresolved bleak/BlueZ-backend issue: after a
            # disconnect(), BlueZ removes and later recreates the D-Bus
            # Device1 object for a non-paired address, and something in
            # this long-lived process's bleak/dbus-fast state (NOT the
            # BlueZ adapter/daemon -- power-cycling the adapter alone does
            # not clear it; NOT plain asyncio-loop staleness -- tearing
            # down and recreating just the event loop does not clear it
            # either) goes stale as a result. The only thing found to
            # reliably clear it is a fresh process. Rather than require a
            # human to notice and manually `systemctl restart
            # rfc2217-portal`, self-heal: exit non-zero so systemd
            # (Restart=on-failure) relaunches a clean process automatically.
            # This request still fails -- there is no way to complete it in
            # a process that is about to exit -- but the caller's *next*
            # attempt, a couple of seconds later, hits a fresh process and
            # succeeds without anyone needing to SSH in. This does mean
            # other slots' serial proxies bounce too; a fix that isolates
            # BLE into its own subprocess would avoid that blast radius but
            # is a larger change than this immediate self-heal.
            print("ble_controller.connect(): wedged BlueZ state detected "
                  "(InProgress) -- exiting for systemd to restart the "
                  "portal process (Restart=on-failure) and self-heal.")
            import threading as _threading
            import os as _os
            _threading.Timer(0.2, lambda: _os._exit(1)).start()
            return {"ok": False, "error": "BLE subsystem wedged -- self-healing, retry in a few seconds"}
        return {"ok": False, "error": f"connect failed: {e}"}


def disconnect() -> dict:
    """Disconnect from the current BLE peripheral."""
    global _client, _address, _name, _state

    with _lock:
        client = _client
        if client is None:
            _state = "idle"
            return {"ok": True}

    try:
        async def _disconnect():
            # Always tell BlueZ to disconnect, even if bleak's cached
            # is_connected flag reads False -- that flag can be stale/wrong
            # while the BlueZ daemon still holds a live connection to the
            # device underneath. Skipping the real Disconnect() call in
            # that case leaves BlueZ's Device1 object connected with
            # nothing ever telling it to close, so the *next* connect()
            # collides with it and fails with org.bluez.Error.InProgress --
            # reproducible with a single connect() -> disconnect() ->
            # connect() cycle, no rapid churn needed. bleak's disconnect()
            # is documented as safe/idempotent to call even when the client
            # already believes it is disconnected.
            await client.disconnect()

        _run_async(_disconnect())
    except Exception as e:
        # Previously silently swallowed -- surface it so a failed/wedged
        # BlueZ disconnect is visible instead of masquerading as success.
        print(f"ble_controller.disconnect(): disconnect() raised: {e!r}")

    with _lock:
        _client = None
        _address = None
        _name = None
        _state = "idle"

    _reset_loop()

    return {"ok": True}


def status() -> dict:
    """Return current BLE connection state."""
    with _lock:
        result = {"ok": True, "state": _state}
        if _state == "connected":
            result["address"] = _address
            result["name"] = _name or _address
        return result


def write(characteristic: str, data: bytes, response: bool = True) -> dict:
    """Write raw bytes to a GATT characteristic."""
    if not available():
        return {"ok": False, "error": "bleak not installed — run: pip3 install bleak"}

    with _lock:
        client = _client
        if client is None or _state != "connected":
            return {"ok": False, "error": "not connected"}

    try:
        async def _write():
            await client.write_gatt_char(characteristic, data, response=response)

        _run_async(_write())
        return {"ok": True, "bytes_written": len(data)}
    except Exception as e:
        return {"ok": False, "error": f"write failed: {e}"}


def shutdown():
    """Stop the event loop and clean up."""
    global _loop
    if _loop and _loop.is_running():
        _loop.call_soon_threadsafe(_loop.stop)
    disconnect()
