#!/usr/bin/env python3
"""Cluster membership registry with heartbeat failure detection.

Single-process, simulated nodes: clients join/heartbeat over HTTP and a
detector transitions silent members alive -> suspect -> dead. Simplified
and SWIM/gossip-inspired; there is no real gossip networking here.
Standard library only.
"""
import json
import os
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

STATUSES = ("alive", "suspect", "dead", "left")


class ValidationError(ValueError):
    pass


class NotFoundError(KeyError):
    pass


class ConflictError(RuntimeError):
    pass


def _check_id(node_id):
    if not isinstance(node_id, str) or not node_id.strip() or len(node_id) > 128:
        raise ValidationError("node_id must be a non-empty string (max 128 chars)")
    if any(c in node_id for c in "/?# \t\r\n"):
        raise ValidationError("node_id must not contain '/', '?', '#', or whitespace")
    return node_id


def _check_incarnation(value):
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValidationError("incarnation must be a non-negative integer")
    return value


class Membership:
    """Thread-safe registry. `clock` is injectable for tests."""

    def __init__(self, suspect_timeout=5.0, dead_timeout=5.0, clock=time.time,
                 max_events=200):
        if suspect_timeout <= 0 or dead_timeout <= 0:
            raise ValueError("timeouts must be positive")
        self.suspect_timeout = float(suspect_timeout)
        self.dead_timeout = float(dead_timeout)
        self.clock = clock
        self._members = {}          # node_id -> member dict
        self._events = deque(maxlen=max_events)
        self._lock = threading.RLock()

    # -- internals ------------------------------------------------------
    def _event(self, kind, node_id, now, detail=""):
        self._events.append({"type": kind, "node_id": node_id,
                             "at": now, "detail": detail})

    @staticmethod
    def _public(member):
        out = dict(member)
        out["metadata"] = dict(member["metadata"])
        return out

    # -- operations -----------------------------------------------------
    def join(self, node_id, address, metadata=None, incarnation=None):
        """Join (or rejoin after dead/left with a higher incarnation).

        Duplicate join while alive/suspect -> ConflictError (409).
        Rejoin after dead/left requires incarnation > the stored one,
        otherwise ConflictError. First join defaults to incarnation 1.
        """
        _check_id(node_id)
        if not isinstance(address, str) or not address.strip() or len(address) > 256:
            raise ValidationError("address must be a non-empty string (max 256 chars)")
        if metadata is None:
            metadata = {}
        if not isinstance(metadata, dict):
            raise ValidationError("metadata must be an object")
        if incarnation is not None:
            _check_incarnation(incarnation)
        now = self.clock()
        with self._lock:
            old = self._members.get(node_id)
            if old is not None:
                if old["status"] in ("alive", "suspect"):
                    raise ConflictError(
                        f"node '{node_id}' is already a member ({old['status']}); "
                        "heartbeat instead, or leave first")
                # dead / left: only a strictly higher incarnation may rejoin,
                # so a stale/zombie incarnation cannot resurrect itself.
                if incarnation is None or incarnation <= old["incarnation"]:
                    raise ConflictError(
                        f"node '{node_id}' is {old['status']} at incarnation "
                        f"{old['incarnation']}; rejoin requires a higher incarnation")
            member = {
                "node_id": node_id,
                "address": address,
                "metadata": dict(metadata),
                "status": "alive",
                "incarnation": incarnation if incarnation is not None else 1,
                "joined_at": now,
                "last_heartbeat": now,
                "suspect_since": None,
            }
            self._members[node_id] = member
            self._event("joined", node_id, now,
                        f"incarnation {member['incarnation']}")
            return self._public(member)

    def heartbeat(self, node_id):
        """Refresh last_heartbeat. Suspect -> alive (recovered).

        Unknown -> NotFoundError. Dead/left -> ConflictError: a bare
        heartbeat never resurrects; rejoin explicitly (higher incarnation).
        """
        _check_id(node_id)
        now = self.clock()
        with self._lock:
            member = self._members.get(node_id)
            if member is None:
                raise NotFoundError(f"unknown node '{node_id}'")
            if member["status"] in ("dead", "left"):
                raise ConflictError(
                    f"node '{node_id}' is {member['status']}; rejoin via "
                    "POST /members with a higher incarnation")
            recovered = member["status"] == "suspect"
            member["status"] = "alive"
            member["last_heartbeat"] = now
            member["suspect_since"] = None
            if recovered:
                self._event("recovered", node_id, now, "heartbeat after suspect")
            return self._public(member)

    def leave(self, node_id):
        """Graceful leave: out of the alive set immediately, not a failure."""
        _check_id(node_id)
        now = self.clock()
        with self._lock:
            member = self._members.get(node_id)
            if member is None:
                raise NotFoundError(f"unknown node '{node_id}'")
            if member["status"] == "left":
                raise ConflictError(f"node '{node_id}' has already left")
            member["status"] = "left"
            member["suspect_since"] = None
            self._event("left", node_id, now, "graceful leave")
            return self._public(member)

    def tick(self, now=None):
        """Run failure detection once. Called by a thread in server mode,
        directly (with a fake clock) in tests. Returns transitions made.

        alive   -- silence >= suspect_timeout ------------------> suspect
        suspect -- a further dead_timeout of silence ----------> dead
        (a very late tick can move alive straight to dead.)
        suspect_since is anchored at last_heartbeat + suspect_timeout, so
        a late tick does not postpone death.
        """
        if now is None:
            now = self.clock()
        transitions = []
        with self._lock:
            for member in self._members.values():
                if member["status"] not in ("alive", "suspect"):
                    continue
                silence = now - member["last_heartbeat"]
                if silence >= self.suspect_timeout + self.dead_timeout:
                    member["status"] = "dead"
                    member["suspect_since"] = None
                    self._event("dead", member["node_id"], now,
                                f"silent {silence:.1f}s")
                    transitions.append((member["node_id"], "dead"))
                elif silence >= self.suspect_timeout and member["status"] == "alive":
                    member["status"] = "suspect"
                    member["suspect_since"] = (
                        member["last_heartbeat"] + self.suspect_timeout)
                    self._event("suspect", member["node_id"], now,
                                f"silent {silence:.1f}s")
                    transitions.append((member["node_id"], "suspect"))
        return transitions

    def get(self, node_id):
        _check_id(node_id)
        with self._lock:
            member = self._members.get(node_id)
            if member is None:
                raise NotFoundError(f"unknown node '{node_id}'")
            return self._public(member)

    def list_members(self, status=None):
        if status is not None and status not in STATUSES:
            raise ValidationError(
                f"status must be one of {', '.join(STATUSES)}")
        with self._lock:
            return [self._public(m) for m in sorted(
                self._members.values(), key=lambda m: m["node_id"])
                if status is None or m["status"] == status]

    def leader(self):
        """Deterministic simplification: smallest alive node_id, or None.

        This is NOT leader election or consensus — every observer of this
        one registry agrees only because there is a single registry.
        Suspect nodes are excluded (they may be gone).
        """
        with self._lock:
            alive = sorted(m["node_id"] for m in self._members.values()
                           if m["status"] == "alive")
            return {"leader": alive[0] if alive else None, "alive": alive}

    def events(self, limit=50):
        if isinstance(limit, bool) or not isinstance(limit, int) \
                or not 1 <= limit <= 1000:
            raise ValidationError("limit must be an integer between 1 and 1000")
        with self._lock:
            return list(self._events)[-limit:]


# ---------------------------------------------------------------------------
# HTTP layer
# ---------------------------------------------------------------------------

def make_handler(registry):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):  # keep stdout clean
            pass

        def _send(self, code, payload):
            body = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _error(self, code, message):
            self._send(code, {"error": message})

        def _body(self):
            length = int(self.headers.get("Content-Length") or 0)
            if length == 0:
                return {}
            if length > 65536:
                raise ValidationError("request body too large (max 65536 bytes)")
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw)
            except (ValueError, UnicodeDecodeError):
                raise ValidationError("request body must be valid JSON")
            if not isinstance(data, dict):
                raise ValidationError("request body must be a JSON object")
            return data

        def _dispatch(self, method):
            parsed = urlparse(self.path)
            parts = [unquote(p) for p in parsed.path.split("/") if p]
            query = parse_qs(parsed.query)
            try:
                if method == "GET" and parts == ["health"]:
                    members = registry.list_members()
                    alive = sum(1 for m in members if m["status"] == "alive")
                    return self._send(200, {"status": "ok",
                                            "members": len(members),
                                            "alive": alive})
                if method == "POST" and parts == ["members"]:
                    data = self._body()
                    unknown = set(data) - {"node_id", "address",
                                           "metadata", "incarnation"}
                    if unknown:
                        raise ValidationError(
                            f"unknown field(s): {', '.join(sorted(unknown))}")
                    if "node_id" not in data or "address" not in data:
                        raise ValidationError("node_id and address are required")
                    member = registry.join(data["node_id"], data["address"],
                                           data.get("metadata"),
                                           data.get("incarnation"))
                    return self._send(201, member)
                if method == "POST" and len(parts) == 3 \
                        and parts[0] == "members" \
                        and parts[2] in ("heartbeat", "leave"):
                    self._body()  # validate JSON if present; fields ignored
                    action = registry.heartbeat if parts[2] == "heartbeat" \
                        else registry.leave
                    return self._send(200, action(parts[1]))
                if method == "GET" and parts == ["members"]:
                    status = query.get("status", [None])[0]
                    return self._send(200, {"members":
                                            registry.list_members(status)})
                if method == "GET" and len(parts) == 2 and parts[0] == "members":
                    return self._send(200, registry.get(parts[1]))
                if method == "GET" and parts == ["leader"]:
                    return self._send(200, registry.leader())
                if method == "GET" and parts == ["events"]:
                    raw_limit = query.get("limit", ["50"])[0]
                    try:
                        limit = int(raw_limit)
                    except ValueError:
                        raise ValidationError("limit must be an integer")
                    return self._send(200, {"events": registry.events(limit)})
                return self._error(404, "not found")
            except ValidationError as exc:
                return self._error(400, str(exc))
            except NotFoundError as exc:
                return self._error(404, str(exc.args[0]) if exc.args else "not found")
            except ConflictError as exc:
                return self._error(409, str(exc))
            except Exception:  # never leak stack traces
                return self._error(500, "internal error")

        def do_GET(self):
            self._dispatch("GET")

        def do_POST(self):
            self._dispatch("POST")

    return Handler


def make_server(port, registry=None):
    registry = registry or Membership()
    return ThreadingHTTPServer(("0.0.0.0", port), make_handler(registry)), registry


def main():
    port = int(os.environ.get("PORT", "8009"))
    registry = Membership(
        suspect_timeout=float(os.environ.get("SUSPECT_TIMEOUT", "5")),
        dead_timeout=float(os.environ.get("DEAD_TIMEOUT", "5")))
    server, _ = make_server(port, registry)

    def detector():
        while True:
            registry.tick()
            time.sleep(0.5)

    threading.Thread(target=detector, daemon=True).start()
    print(f"cluster-membership listening on :{port} "
          f"(suspect after {registry.suspect_timeout}s silence, "
          f"dead after {registry.suspect_timeout + registry.dead_timeout}s)",
          flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
