# 09, Metrics

Built on 2026-11-02. Recorded on 2026-12-04 from
`plans/completed/01-high-availability.md`, section "Metrics". The tests
are in that plan's section "Tests", and their results were not recorded.

## Metrics

Each instance pod runs a second container, `metrics`, with
[redis_exporter](https://github.com/oliver006/redis_exporter). It reads
its own server at `redis://127.0.0.1:6379`, with the password from
`<name>-app` in the variable `REDIS_PASSWORD`, and serves on port 9121,
the container port named `metrics`. Before this, a user ran one
redis_exporter Deployment per `Redis` pointed at `<name>-rw`, which saw
only the primary. Beside each instance, every replica reports its own
link, offset, and memory, and the series keep redis_exporter's names,
so the dashboards and alert rules written for it work unchanged.
redis_exporter reads Valkey as it reads Redis, and the e2e scenario
runs it against both engines.

The operator pins the exporter's image, which `spec.metrics.image`
overrides. The container requests a little CPU and memory and has a
memory limit, so an exporter that leaks cannot take the node's memory
from the server. `spec.metrics.enabled` defaults to true, and false
leaves the container out. `spec.metrics.checkSingleKeys` passes keys to
redis_exporter's `-check-single-keys`, joined with commas, so a user can
alert on a queue's length, such as a Celery `celery` list. The CRD
refuses a key with a comma, which would split into two.

The exporter counts toward the pod's readiness, as every container
does, so an exporter that crashes takes its pod out of the Services
until it restarts, and an exporter image that cannot be pulled holds a
roll at the first replica. That is the cost of reading each server
over the loopback from its own pod, and `enabled: false` removes it.
When a pod waits on a container other than `redis`, the canary's
failure reason names that container.

Adding the exporter, and any later change to `spec.metrics`, changes
the pod template, so every existing `Redis` rolls once through
"Rolling a change" in [01-high-availability.md](01-high-availability.md) when the operator that adds it first runs.

The instance manager adds no role label to the series. The PodMonitor
in `deploy/monitoring` copies the pod's `redis.guid.foo/role` into the
target label `redis_role`, and redis_exporter's `redis_instance_info`
already carries the server's own view as `role` (`master` or `slave`).
A query that wants the server's view on another series joins on it:

```promql
redis_memory_used_bytes * on (namespace, pod) group_left (role) redis_instance_info
```

The target label is `redis_role`, not `role`, because a target label
named `role` would rename `redis_instance_info`'s own to
`exported_role` and break the queries written for redis_exporter.

### The monitoring component

`deploy/monitoring` is a kustomize Component that a cluster with the
Prometheus Operator takes beside the base. It holds:

- a PodMonitor for the operator's port `metrics`, whose `jobLabel`
  takes the job from the pods' `app` label, so the rules find
  `job="redis-operator"` in any namespace;
- a PodMonitor for every pod with the label `redis.guid.foo/cluster`
  in every namespace, on the port `metrics`, which adds `redis` from
  that label and `redis_role` from the role label;
- a PrometheusRule with the alerts below;
- a Grafana dashboard, as a ConfigMap labeled `grafana_dashboard` in
  the namespace `monitoring`: the role of each instance, commands per
  second, memory against `maxmemory`, clients, replication offsets and
  lag, the single keys, failovers and switchovers by reason, and the
  operator's leader and reconcile errors.

| Alert | Expression | For | Why the wait |
|---|---|---|---|
| `RedisOperatorNoLeader` | `sum(redis_operator_leader) < 1`, or no series | 5m | a standby takes the Lease within a lease duration |
| `RedisRepeatedFailovers` | three or more failovers in an hour | 0 | the count is the wait |
| `RedisDown` | `redis_up == 0` or the exporter's `up == 0` | 5m | a restarting server answers within its liveness window, and a deleted pod's target leaves instead of going down |
| `RedisNoPrimary` | a `Redis` has targets and none labeled `primary` | 3m | no pod is `primary` during a switchover or a failover, for seconds |
| `RedisReplicationLinkDown` | `redis_master_link_up == 0` | 5m | every replica detaches during a failover, and a new replica's link is down until its first sync ends |
| `RedisReplicaLagging` | `redis_connected_slave_lag_seconds > 30` | 5m | a replica acknowledges every second |
| `RedisMemoryNearMaxmemory` | used over 90% of `maxmemory`, `noeviction` only | 15m | with an eviction policy, a full server is a cache doing its job |

`RedisNoPrimary` reads the role label from `up`, not `redis_up`, so a
primary whose exporter is down still counts as a primary, and
`RedisDown` reports the exporter. `RedisRepeatedFailovers` counts
across every `Redis`, because the operator's counter has no label for
the `Redis`.
