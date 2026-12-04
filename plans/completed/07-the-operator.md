# 07, The operator

Built on 2026-11-01; its poll of the instance managers changed on
2026-11-06 and 2026-11-07. Recorded on 2026-12-04 from
`plans/00-design.md`, section "The operator". The test results were not
recorded.

## The operator

The operator runs two replicas that elect a leader through a Lease, as
[healthchecks-operator](https://github.com/chrisguidry/healthchecks-operator)
does. It talks to the API server over HTTP with
no client-go and no controller framework. It reconciles from watches of
`Redis`, Pods, Leases, StatefulSets, Nodes, `Backup`s, and
`ScheduledBackup`s, and from a poll of each instance manager's
`/status`. Each `Redis` has a poller, keyed by its UID, that asks every
manager once a second on the leader's context, apart from the passes.
Each pass decides from a snapshot of the latest whole poll, because a
scale-down and a failover's choice of the next primary need the
reports of one poll together. The poller wakes a pass when a report's
role, link, readiness, or error changes, and when the target's silence
reaches the failure threshold, so a failover waits for no timer. A
backstop pass every 2 seconds covers what time moves and no event
announces: a pending failover's wait, a switchover's deadline, a
canary's soak, and backup schedules. It serves Prometheus metrics, prefixed
`redis_operator_`, on port 9200, or on `METRICS_PORT`. `CANARY_SOAK` and
`CANARY_TIMEOUT` override the rollout timings of
[04-upgrades.md](04-upgrades.md).

Its watches keep the rules of [liken](https://github.com/liken-sh/liken)'s operator guide, as
healthchecks-operator's do, from the same `kube_watch.go` and
`kube_store.go`: a watch that ends resumes from its last version, only a
`410 Gone` lists again, and a watch's life from its `200` decides the
backoff. Every event updates its store, and wakes a pass only when the
trimmed object differs from the stored copy in more than its
`resourceVersion` and the status the operator last wrote. A Lease is
trimmed to its holder, so a renewal wakes nothing. A status write that
gets `409 Conflict` wakes the next pass at once.

For each `Redis` it applies a StatefulSet with `podManagementPolicy:
Parallel` and `updateStrategy: OnDelete`. The StatefulSet gives stable
pod names and volume claims. The operator decides which pod restarts and
when, so a change rolls the replicas first, then switches over, then
rolls the old primary.

Conditions follow the Kubernetes rule that liken's `conditions.Set`
keeps: `lastTransitionTime` moves only when the status changes. The
operator logs each decision, and posts an Event for each one
([08-events.md](08-events.md)).
