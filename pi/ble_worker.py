"""
Standalone BLE worker subprocess.

Runs the same bleak-based logic as ble_controller.py, but in its own
disposable OS process, listening on a local-only (127.0.0.1) HTTP port.
Isolating BLE this way means a wedged Bluetooth/D-Bus state (see
ble_controller.py's comments on the InProgress bug) only ever costs
restarting this one small, otherwise-empty process -- never the main
portal process, and never any other slot's serial/JTAG proxy.

Usage: python3 ble_worker.py <port>

Not meant to be run by hand in normal operation -- ble_supervisor.py
spawns and supervises this.
"""
import http.server
import json
import sys

import ble_controller as bc


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass  # quiet -- the supervisor logs on its side

    def _send(self, obj, status=200):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        length = int(self.headers.get("Content-Length", 0))
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length))

    def do_GET(self):
        if self.path == "/status":
            self._send(bc.status())
        elif self.path == "/ping":
            self._send({"ok": True})
        else:
            self._send({"ok": False, "error": "not found"}, 404)

    def do_POST(self):
        try:
            body = self._read_json()
        except Exception as e:
            self._send({"ok": False, "error": f"bad request: {e}"}, 400)
            return

        if self.path == "/scan":
            self._send(bc.scan(timeout=body.get("timeout", 0), name_filter=body.get("name_filter", "")))
        elif self.path == "/connect":
            self._send(bc.connect(body.get("address", "")))
        elif self.path == "/disconnect":
            self._send(bc.disconnect())
        elif self.path == "/write":
            try:
                data = bytes.fromhex(body.get("data", ""))
            except ValueError:
                self._send({"ok": False, "error": "invalid hex data"}, 400)
                return
            self._send(bc.write(body.get("characteristic", ""), data, response=body.get("response", True)))
        else:
            self._send({"ok": False, "error": "not found"}, 404)


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8099
    # Threading server: a slow scan() shouldn't block a concurrent /ping
    # readiness check from the supervisor.
    server = http.server.ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.serve_forever()


if __name__ == "__main__":
    main()
