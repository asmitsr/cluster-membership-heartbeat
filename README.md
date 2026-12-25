# 09 — Cluster Membership (heartbeat failure detection)

A membership registry that tracks which nodes in a cluster are alive, using
heartbeats and a two-stage failure detector (`alive → suspect → dead`),
inspired by the SWIM/gossip family of protocols.

**Honest scope:** this is a single-process registry with simulated nodes.
Clients join and heartbeat over HTTP; there is no real gossip networking, no
peer-to-peer probing, and no consensus. State is in memory and lost on
restart. Python 3 standard library only — nothing to install.

## Architecture

```
            heartbeat                silence ≥ suspect_timeout (5s)
  ┌─────────────────────┐   ┌──────────────────────────────────┐
  │                     ▼   ▼                                  │
  │   ┌────────┐      ┌─────────┐   further dead_timeout    ┌──────┐
  └──▶│ alive  │─────▶│ suspect │────────────(5s)──────────▶│ dead │
      └────────┘      └─────────┘                            └──────┘
          │                ▲   │                                │
          │                └───┘ heartbeat = recovered          │ rejoin only
          │ leave (graceful, immediate)                         │ with higher
          ▼                                                     ▼ incarnation
      ┌────────┐                                          back to alive
      │  left  │──── rejoin only with higher incarnation ──────▶
      └────────┘
```

- **Registry** (`Membership` in `app.py`): thread-safe (one lock) dict of
  members — `node_id`, `address`, `metadata`, `status`, `incarnation`,
  `joined_at`, `last_heartbeat`, `suspect_since` — plus a bounded ring
  (default 200) of membership events.
- **Detector**: `tick(now)` runs the transitions above. In server mode a
  background thread calls it every 0.5s; in tests it is called directly with
  a fake clock, so timeouts are tested deterministically with no sleeping.
  `suspect_since` is anchored at `last_heartbeat + suspect_timeout`, so a
  late tick never postpones a death.
- **Rules**: duplicate join while `alive`/`suspect` → `409` (heartbeat
  instead). Heartbeat from an unknown node → `404`. A bare heartbeat never
  resurrects a `dead`/`left` node (`409`); rejoining requires an explicit
  `POST /members` with a strictly higher `incarnation` than the stored one,
  so a stale incarnation cannot come back from the dead. Graceful `leave`
  removes a node from the alive set immediately and is recorded as `left`,
  never as a failure.
- **Leader**: `GET /leader` returns the smallest `alive` `node_id`
  (suspects excluded). A deterministic convenience view — see the lesson
  below for why this is not election.

Timeouts are configurable: `SUSPECT_TIMEOUT` and `DEAD_TIMEOUT` (seconds,
default 5 each), port via `PORT` (default 8009).

## The system-design lesson

**Failure detection is guessing.** A silent node might be dead, or merely
slow — a long GC pause, a congested network, a busy disk. No timeout can
distinguish "crashed" from "hasn't answered yet", so every detector trades
**detection speed against false positives**: short timeouts react fast but
expel healthy nodes; long timeouts are safe but leave traffic flowing to
corpses.

- The **`suspect` state** is the compromise: stop trusting the node (it
  leaves the leader view) but give it a grace window to prove it was only
  slow. A heartbeat during suspicion is a cheap false-positive recovery
  instead of an expensive rejoin.
- **Incarnation numbers** (from SWIM) solve the zombie problem: when a node
  is declared dead and later returns, a higher incarnation proves this is a
  fresh start, and lets the cluster ignore stale messages from the old one.
- **Leader-by-smallest-id is not consensus.** It only "works" here because
  one registry holds the single truth. In a real cluster each node has its
  own, possibly divergent membership view; two partitions would each elect
  their own smallest-id leader (split-brain). Real election needs a quorum
  protocol (Raft/Paxos) or a coordination service — agreement, not just a
  deterministic function over possibly different inputs.

## API

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | `{"status":"ok","members":N,"alive":M}` |
| `POST` | `/members` | Join / rejoin. Body: `{"node_id","address","metadata"?,"incarnation"?}` → `201` member; `409` duplicate or stale incarnation; `400` bad input |
| `POST` | `/members/{node_id}/heartbeat` | Refresh heartbeat; suspect → alive. `404` unknown, `409` dead/left |
| `POST` | `/members/{node_id}/leave` | Graceful leave → `left`. `404` unknown, `409` already left |
| `GET` | `/members` | All members, sorted by `node_id`; optional `?status=alive\|suspect\|dead\|left` |
| `GET` | `/members/{node_id}` | One member; `404` unknown |
| `GET` | `/leader` | `{"leader": <smallest alive node_id or null>, "alive": [...]}` |
| `GET` | `/events` | Recent membership events (`joined`/`suspect`/`dead`/`recovered`/`left`), optional `?limit=` (1–1000, default 50) |

Errors are JSON: `{"error": "..."}` with `400`/`404`/`409` — no stack traces.

## curl examples

```bash
# join two nodes
curl -X POST localhost:8009/members -H 'Content-Type: application/json' \
  -d '{"node_id":"node-a","address":"10.0.0.1:9000","metadata":{"zone":"a"}}'
curl -X POST localhost:8009/members -H 'Content-Type: application/json' \
  -d '{"node_id":"node-b","address":"10.0.0.2:9000"}'

# heartbeat (repeat every couple of seconds to stay alive)
curl -X POST localhost:8009/members/node-a/heartbeat

# views
curl localhost:8009/members
curl 'localhost:8009/members?status=alive'
curl localhost:8009/members/node-a
curl localhost:8009/leader
curl localhost:8009/events

# stop heartbeating node-b: after ~5s it is suspect, after ~10s dead.
# bring it back with a higher incarnation (first join defaults to 1):
curl -X POST localhost:8009/members -H 'Content-Type: application/json' \
  -d '{"node_id":"node-b","address":"10.0.0.2:9000","incarnation":2}'

# graceful leave
curl -X POST localhost:8009/members/node-a/leave
```

## Run

```bash
python3 app.py            # PORT=8009 by default
PORT=9000 SUSPECT_TIMEOUT=3 DEAD_TIMEOUT=3 python3 app.py
```

## Test

```bash
python3 -m unittest -v
```

Tests drive the detector with a fake clock (no real waiting) and include an
HTTP smoke test on an ephemeral port.

## Scaling to production

What a real system does differently — none of this is implemented here:

- **SWIM/gossip protocol**: instead of a central registry, each node probes
  a random peer (directly, then indirectly through others) and gossips
  membership changes epidemically. No single point of failure, detection
  load is O(1) per node, and incarnation numbers refute false suspicions.
- **Phi-accrual failure detectors** (Cassandra/Akka): instead of a fixed
  timeout, model the heartbeat inter-arrival distribution and output a
  suspicion level φ, adapting to each link's actual jitter.
- **Leases in etcd/ZooKeeper**: nodes hold TTL leases / ephemeral znodes;
  the coordination service — itself quorum-replicated — declares death when
  the lease expires, giving one agreed membership view and a safe basis for
  leader election.
- **Split-brain handling**: partitions must not both act as leader; quorum
  intersection, fencing tokens (monotonic incarnation/epoch checked by
  downstream storage), and refusing writes without quorum are the standard
  defences.
- Plus the usual: persistence/replication of the registry itself,
  authentication of node identities (so a node cannot heartbeat for another),
  and metrics/alerting on suspect→dead rates to tune timeouts.
