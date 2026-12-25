import json
import threading
import unittest
import urllib.error
import urllib.request

from app import ConflictError, Membership, NotFoundError, ValidationError, make_server


class FakeClock:
    def __init__(self, start=1000.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


def fresh():
    clock = FakeClock()
    # suspect after 5s silence, dead after 5s more (10s total)
    return Membership(suspect_timeout=5, dead_timeout=5, clock=clock), clock


class MembershipTest(unittest.TestCase):
    def test_join_and_heartbeat_keeps_alive(self):
        reg, clock = fresh()
        member = reg.join("node-a", "10.0.0.1:9000", {"zone": "a"})
        self.assertEqual(member["status"], "alive")
        self.assertEqual(member["incarnation"], 1)
        for _ in range(5):  # heartbeat every 4s: never silent long enough
            clock.advance(4)
            reg.heartbeat("node-a")
            self.assertEqual(reg.tick(), [])
        self.assertEqual(reg.get("node-a")["status"], "alive")
        self.assertEqual(reg.get("node-a")["last_heartbeat"], clock.now)

    def test_suspect_after_timeout(self):
        reg, clock = fresh()
        reg.join("node-a", "10.0.0.1:9000")
        clock.advance(4.9)
        self.assertEqual(reg.tick(), [])
        clock.advance(0.2)  # 5.1s silence
        self.assertEqual(reg.tick(), [("node-a", "suspect")])
        member = reg.get("node-a")
        self.assertEqual(member["status"], "suspect")
        self.assertEqual(member["suspect_since"], 1005.0)  # anchored, not tick time

    def test_dead_after_longer_silence(self):
        reg, clock = fresh()
        reg.join("node-a", "10.0.0.1:9000")
        clock.advance(6)
        reg.tick()
        self.assertEqual(reg.get("node-a")["status"], "suspect")
        clock.advance(3.9)  # 9.9s total: still only suspect
        reg.tick()
        self.assertEqual(reg.get("node-a")["status"], "suspect")
        clock.advance(0.2)  # 10.1s total
        self.assertEqual(reg.tick(), [("node-a", "dead")])
        self.assertEqual(reg.get("node-a")["status"], "dead")
        # A very late first tick goes straight to dead.
        reg2, clock2 = fresh()
        reg2.join("node-b", "10.0.0.2:9000")
        clock2.advance(60)
        self.assertEqual(reg2.tick(), [("node-b", "dead")])

    def test_suspect_recovers_on_heartbeat(self):
        reg, clock = fresh()
        reg.join("node-a", "10.0.0.1:9000")
        clock.advance(7)
        reg.tick()
        self.assertEqual(reg.get("node-a")["status"], "suspect")
        member = reg.heartbeat("node-a")  # false positive: it was just slow
        self.assertEqual(member["status"], "alive")
        self.assertIsNone(member["suspect_since"])
        clock.advance(4)
        self.assertEqual(reg.tick(), [])  # silence clock restarted
        self.assertIn("recovered", [e["type"] for e in reg.events()])

    def test_dead_node_rejoin_requires_higher_incarnation(self):
        reg, clock = fresh()
        reg.join("node-a", "10.0.0.1:9000", incarnation=3)
        clock.advance(11)
        reg.tick()
        self.assertEqual(reg.get("node-a")["status"], "dead")
        with self.assertRaises(ConflictError):
            reg.heartbeat("node-a")  # bare heartbeat never resurrects
        with self.assertRaises(ConflictError):
            reg.join("node-a", "10.0.0.1:9000")  # no incarnation
        with self.assertRaises(ConflictError):
            reg.join("node-a", "10.0.0.1:9000", incarnation=3)  # not higher
        member = reg.join("node-a", "10.0.0.9:9000", incarnation=4)
        self.assertEqual(member["status"], "alive")
        self.assertEqual(member["incarnation"], 4)
        self.assertEqual(member["address"], "10.0.0.9:9000")

    def test_graceful_leave_is_immediate_and_distinct(self):
        reg, clock = fresh()
        reg.join("node-a", "10.0.0.1:9000")
        reg.join("node-b", "10.0.0.2:9000")
        member = reg.leave("node-a")
        self.assertEqual(member["status"], "left")
        self.assertEqual([m["node_id"] for m in reg.list_members("alive")],
                         ["node-b"])
        clock.advance(60)
        self.assertEqual(reg.tick(), [("node-b", "dead")])  # left never "dies"
        self.assertEqual(reg.get("node-a")["status"], "left")
        with self.assertRaises(ConflictError):
            reg.leave("node-a")  # already left
        with self.assertRaises(ConflictError):
            reg.heartbeat("node-a")
        # Rejoin after leave also needs a higher incarnation.
        self.assertEqual(reg.join("node-a", "10.0.0.1:9000", incarnation=2)
                         ["status"], "alive")

    def test_leader_is_smallest_alive_and_changes_on_death(self):
        reg, clock = fresh()
        self.assertEqual(reg.leader(), {"leader": None, "alive": []})
        reg.join("node-c", "10.0.0.3:9000")
        reg.join("node-a", "10.0.0.1:9000")
        reg.join("node-b", "10.0.0.2:9000")
        self.assertEqual(reg.leader()["leader"], "node-a")
        # Leader goes silent; others keep heartbeating.
        for _ in range(3):
            clock.advance(4)
            reg.heartbeat("node-b")
            reg.heartbeat("node-c")
            reg.tick()
        self.assertEqual(reg.get("node-a")["status"], "dead")
        self.assertEqual(reg.leader(), {"leader": "node-b",
                                        "alive": ["node-b", "node-c"]})
        # A suspect node is excluded from leadership too.
        clock.advance(6)
        reg.heartbeat("node-c")
        reg.tick()
        self.assertEqual(reg.get("node-b")["status"], "suspect")
        self.assertEqual(reg.leader()["leader"], "node-c")

    def test_events_recorded_in_order_and_bounded(self):
        clock = FakeClock()
        reg = Membership(suspect_timeout=5, dead_timeout=5, clock=clock,
                         max_events=4)
        reg.join("node-a", "10.0.0.1:9000")
        clock.advance(6)
        reg.tick()                       # suspect
        reg.heartbeat("node-a")          # recovered
        reg.leave("node-a")              # left
        reg.join("node-a", "10.0.0.1:9000", incarnation=2)  # joined again
        events = reg.events()
        self.assertEqual([e["type"] for e in events],
                         ["suspect", "recovered", "left", "joined"])
        self.assertTrue(all(e["node_id"] == "node-a" for e in events))
        self.assertEqual([e["at"] for e in events],
                         sorted(e["at"] for e in events))
        self.assertEqual(len(reg.events(limit=2)), 2)

    def test_duplicate_join_conflict_and_validation(self):
        reg, _ = fresh()
        reg.join("node-a", "10.0.0.1:9000")
        with self.assertRaises(ConflictError):
            reg.join("node-a", "10.0.0.1:9000")  # already alive: 409
        with self.assertRaises(NotFoundError):
            reg.heartbeat("ghost")
        with self.assertRaises(NotFoundError):
            reg.get("ghost")
        with self.assertRaises(NotFoundError):
            reg.leave("ghost")
        for bad in [("", "x"), ("has space", "x"), ("a/b", "x"),
                    ("ok", ""), ("ok", None), (123, "x")]:
            with self.assertRaises(ValidationError):
                reg.join(bad[0], bad[1])
        with self.assertRaises(ValidationError):
            reg.join("ok", "x", metadata="not-a-dict")
        with self.assertRaises(ValidationError):
            reg.join("ok", "x", incarnation=-1)
        with self.assertRaises(ValidationError):
            reg.list_members("bogus-status")

    def test_status_filter(self):
        reg, clock = fresh()
        reg.join("node-a", "10.0.0.1:9000")
        reg.join("node-b", "10.0.0.2:9000")
        reg.leave("node-b")
        self.assertEqual([m["node_id"] for m in reg.list_members()],
                         ["node-a", "node-b"])
        self.assertEqual([m["node_id"] for m in reg.list_members("left")],
                         ["node-b"])
        self.assertEqual(reg.list_members("dead"), [])


class HttpSmokeTest(unittest.TestCase):
    def setUp(self):
        self.registry, self.clock = fresh()
        self.server, _ = make_server(0, self.registry)  # ephemeral port
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def call(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, method=method,
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    def test_http_flow(self):
        status, body = self.call("GET", "/health")
        self.assertEqual((status, body["status"]), (200, "ok"))

        status, body = self.call("POST", "/members",
                                 {"node_id": "node-a",
                                  "address": "10.0.0.1:9000"})
        self.assertEqual(status, 201)
        self.assertEqual(body["status"], "alive")

        status, _ = self.call("POST", "/members",
                              {"node_id": "node-a", "address": "x"})
        self.assertEqual(status, 409)  # duplicate join

        status, body = self.call("POST", "/members/node-a/heartbeat", {})
        self.assertEqual((status, body["status"]), (200, "alive"))

        status, body = self.call("POST", "/members/ghost/heartbeat", {})
        self.assertEqual(status, 404)
        self.assertIn("error", body)

        status, _ = self.call("POST", "/members", {"node_id": "node-b"})
        self.assertEqual(status, 400)  # missing address

        status, body = self.call("GET", "/members?status=alive")
        self.assertEqual([m["node_id"] for m in body["members"]], ["node-a"])
        status, _ = self.call("GET", "/members?status=bogus")
        self.assertEqual(status, 400)

        status, body = self.call("GET", "/members/node-a")
        self.assertEqual((status, body["node_id"]), (200, "node-a"))
        status, _ = self.call("GET", "/members/ghost")
        self.assertEqual(status, 404)

        status, body = self.call("GET", "/leader")
        self.assertEqual(body["leader"], "node-a")

        status, body = self.call("POST", "/members/node-a/leave", {})
        self.assertEqual((status, body["status"]), (200, "left"))
        status, body = self.call("GET", "/leader")
        self.assertIsNone(body["leader"])

        status, body = self.call("GET", "/events")
        self.assertEqual([e["type"] for e in body["events"]],
                         ["joined", "left"])
        status, _ = self.call("GET", "/nope")
        self.assertEqual(status, 404)


if __name__ == "__main__":
    unittest.main()
