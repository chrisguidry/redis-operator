# Milestone 1: high availability

A `Redis` with three instances keeps one writable primary through a
primary crash, an operator crash, a node drain, a frozen process, and a
spec change, and loses no write that a client confirmed with `WAIT 1`.
"Who decides failover" gives the failover design. This document also
gives the resource, the objects the operator makes, the timings, and the
tests.

The milestone ships in two releases. The second adds the failover
quorum, the partition test in which the primary's clients still reach
it, ACL users, and TLS.

On 2026-12-04 the sections "Resources", "Who decides failover", and
"Testing" moved here from `00-design.md`, and the sections on Events,
metrics, users, and TLS moved to [08-events.md](08-events.md),
[09-metrics.md](09-metrics.md), [10-users.md](10-users.md), and
[11-tls.md](11-tls.md).

## Resources (from `00-design.md`)

The API group is `redis.guid.foo`, version `v1alpha1`.

- `Redis` is one primary and zero or more replicas. `instances: 1` is a
  single Redis, and `instances: 3` is a primary with two replicas.
  Scaling from one to three is an edit, not a migration.
- `RedisCluster` is sharded Redis Cluster. It is not built yet. It is a
  kind of its own because sharding changes the client contract: a client
  must follow `MOVED` and `ASK` redirects, and a command across slots
  fails with `CROSSSLOT`. No router hides that from clients, so a
  `Redis` cannot become a `RedisCluster` in place, and each topology
  fails over through different code.
- `Backup` is one snapshot of a `Redis`, and `ScheduledBackup` makes
  `Backup`s on a cron schedule ([02-backups.md](02-backups.md)). Both
  name their `Redis` in `spec.redis`.
- Both data kinds take `engine: redis | valkey`. Redis 8 and Valkey
  speak the same protocol, and the operator uses only commands that both
  have.

Two kinds risk the drift that the four kinds of
[OT-CONTAINER-KIT/redis-operator](https://github.com/OT-CONTAINER-KIT/redis-operator)
show, where a feature reaches one kind and not another (issues #1462,
#1542). The defenses: both kinds embed the same Go structs for the
engine, storage, auth, TLS, and memory; a test checks that both CRDs
expose them; children of each kind get names that cannot collide, the
problem valkey-operator met in issue #531; and a `Backup` will name its
source as `{kind, name}` once a second kind exists. Today it names a
`Redis` by `spec.redis`, because only one kind exists.

The decision to revisit: if sharded mode also runs under the operator's
authority (`cluster-replica-no-failover yes` plus
`CLUSTER FAILOVER TAKEOVER`), both kinds share one failover engine, and
one kind with an optional `cluster` block becomes the better shape.

## Who decides failover (from `00-design.md`)

The operator decides. Sentinel does not run.

Five adversarial reviews argued the question, three on failover and two
on the kinds. The reviews for operator-decided failover and for the
best hybrid converged on CNPG's design. The review for Sentinel
identified the two costs of that design, which this document accepts
below.

The case against Sentinel, from a production incident and from
`src/sentinel.c`:

- Sentinel resolves hostnames inside its single event loop
  (`createSentinelAddr` calls `anetResolve`, a blocking `getaddrinfo`).
  A stalled lookup delays the loop past the TILT trigger, and a
  sentinel in TILT runs no part of a failover for 30 seconds
  (`sentinelCheckTiltCondition`). In the incident, the sentinel that
  led a failover promoted a replica, then entered TILT before it
  published the new epoch.
- Agreement is gossip plus epochs. A second sentinel that had not seen
  the new epoch saw a replica claiming to be master while the old master
  still looked sane, and it ran `+convert-to-slave` on the new master.
  There was no master for about a minute.
- Nothing fences an old master. Sentinel promotes with a bare
  `REPLICAOF NO ONE` and never pauses the old one. Jepsen measured
  Sentinel losing acknowledged writes under partition
  ([Call me maybe: Redis](https://aphyr.com/posts/283-call-me-maybe-redis)).
- Sentinel's coordinated failover, which closes the epoch gap for a
  planned switchover, exists only in Valkey 9.0 and later. Redis 8 does
  not have it.

The design instead:

1. **The decision is a record in the API.** `status.targetPrimary` on
   the `Redis` names the instance that should be primary. The operator
   changes it in two steps when the primary fails: first to `pending`,
   so every instance stops following the old primary, then to the
   replica with the highest replication offset. Writes to the status are
   guarded by `resourceVersion`, so a stale operator's write fails.
2. **The primary holds a Lease.** An instance may run as primary only
   while it holds the `<name>-primary` Lease. An instance that is the
   target takes the Lease when it is empty, or after it has watched the
   Lease's renew time stay unchanged for the lease duration on its own
   monotonic clock, so clock skew between machines does not shorten the
   wait. This is CNPG's primary lease
   (`internal/cmd/manager/instance/run/lease/`).
3. **The primary fences itself.** A primary that cannot renew its Lease
   for the renew deadline asks its peers. If a peer cannot be reached or
   names a different target, it detaches: it points `REPLICAOF` at an
   unreachable address, which makes its Redis a read-only replica that
   keeps its data, and it closes its client connections. If every peer
   agrees with it, it keeps serving, so an API server outage alone stops
   no healthy primary. Past the deadline it asks before each read of the
   API server, and it asks every peer at once under one peer timeout, so
   its writes stop within a peer timeout of the deadline, before the
   target can take the Lease.
4. **Redis fences itself too.** With replicas, every instance runs with
   `min-replicas-to-write` and `min-replicas-max-lag`, so a primary that
   loses its replicas refuses writes even if its instance manager is
   stalled (`checkGoodReplicasStatus` in `src/replication.c`).
5. **No instance starts as primary unless it holds the Lease.** An
   instance that starts without it starts as a replica of the Lease
   holder, or detached when there is none. An instance that restarts
   with no data on disk, because it has no persistent storage or lost
   its volume, releases the Lease it holds instead of serving an empty
   dataset as primary. When every instance restarts with no data, the
   operator starts an empty dataset on instance 0 and sets the
   condition `DataLost`.
6. **A planned switchover uses Redis's own `FAILOVER`.** The operator
   moves `targetPrimary` to a replica. The primary's instance manager
   runs `FAILOVER TO <ip> <port> TIMEOUT <ms>`, which pauses writes,
   waits until the replica has acknowledged the primary's whole offset,
   and only then swaps the roles. If the timeout passes, Redis aborts
   and nothing changes. Both engines have this command.
7. **A drain triggers the switchover before eviction.** A
   PodDisruptionBudget with `minAvailable: 1` covers the primary, so an
   eviction cannot take it. The operator watches Nodes, and when the
   primary's node is cordoned it switches over to a replica on a node
   that is not. The old primary is then a replica, and the eviction
   proceeds. A primary pod deleted directly asks for the same
   switchover: its instance manager gets SIGTERM, annotates its pod with
   `redis.guid.foo/switchover-requested`, and keeps serving until the
   operator has moved the Lease or 20 seconds have passed.
8. **Clients connect through a Service.** `<name>-rw` selects the pod
   that holds the Lease while it is also the target, by a role label the
   operator writes, and `<name>-ro` selects the replicas. Any Redis
   client works. A demoted Redis answers writes with `READONLY`, which
   clients take for an application error, so a primary that steps down
   closes its clients' connections, as Sentinel does, and they
   reconnect through the Service. It does so only after the label has
   left its pod, or they would reconnect to it.
   [01-high-availability.md](01-high-availability.md) gives the steps.

### What this design costs

- **Detection is slower than Sentinel's.** The operator polls each
  instance manager, and an unplanned failover waits for the failed
  primary's Lease to expire. Failover takes about 20 seconds. Sentinel
  takes 5 to 8. The operator never waits for Kubernetes to mark a node
  NotReady, which takes 40 to 55 seconds.
- **No failover while the API server is down.** A primary that its
  peers agree on keeps serving, but a primary that dies during the
  outage stays dead until the API server returns. CNPG makes the same
  choice.
- **Our code decides.** The Lease protocol follows CNPG's, which CNPG
  checks with a TLA+ model (`tla/primary-lease`). Its safety holds only
  for bounded clock skew between machines.

### What users can rely on

- A planned switchover, for a drain or a spec change, loses no write.
- After an unplanned failover, every write that the client confirmed
  with `WAIT n`, for `n` at least `minReplicasToWrite` and at least 1,
  survives. The failover names the next primary only once it has
  reached enough instances that one of them holds every such write,
  unless a person forces it
  ([01-high-availability.md](01-high-availability.md), "The failover
  quorum"). Writes that no replica acknowledged can be lost: Redis
  replicates asynchronously, and no design changes that.
- Two instances never accept writes at once for longer than about the
  lease duration.
- An instance that a scale-down removed and a scale-up brought back on
  its retained volume does not count toward the quorum, and is not
  promoted, until it has followed a primary again, so a quorum of such
  instances cannot promote stale data over the primary's writes. The
  operator records those instances in `status.retiredInstances`
  before the StatefulSet shrinks, and excludes one only once the
  StatefulSet no longer holds its ordinal; an
  instance that restarts on its volume for any other reason counts as
  before ([01-high-availability.md](01-high-availability.md),
  "The failover quorum").
- If the primary's instance manager and a replica's instance manager
  stall at the same time, the stalled replica does not count toward the
  quorum. When the instances that answer might lack a confirmed write
  without it, as with three instances and `WAIT 1`, the failover waits,
  and the Redis has no primary until a stalled manager answers again.

## The resource

```yaml
apiVersion: redis.guid.foo/v1alpha1
kind: Redis
metadata:
  name: cache
spec:
  engine: valkey          # redis (default) | valkey
  image: ""               # default: the operator's DEFAULT_REDIS_IMAGE or DEFAULT_VALKEY_IMAGE
  instances: 3            # default 1
  memory: 1Gi             # the container's memory limit; maxmemory is derived from it
  maxmemoryPolicy: noeviction
  storage:                # optional; without it, data lives in an emptyDir
    size: 4Gi
    storageClassName: ""
  minReplicasToWrite: 1   # default 1 when instances > 1, else 0; see "Scaling"
  cpu: 100m               # the container's CPU request; there is no CPU limit
  nodeSelector: {}
  tolerations: []
  priorityClassName: ""
  metrics:                # see 09-metrics.md
    enabled: true         # default true; false removes the exporter
    image: ""             # default: the operator's DEFAULT_EXPORTER_IMAGE
    checkSingleKeys: []   # keys whose value or length the exporter reports
  users:                  # ACL users beside the default user; see 10-users.md
    - {name: app, password: {secret: app-user, key: password}, rules: "~app:* +@all"}
  tls:                    # see 11-tls.md
    issuerRef: {name: ca, kind: ClusterIssuer}   # or secret: <name>
    plaintext: false
status:
  observedGeneration: 3
  targetPrimary: cache-0
  currentPrimary: cache-0
  readyInstances: 3
  minReplicasToWrite: 1
  instances:
    - {name: cache-0, role: primary, ready: true, offset: 1234}
    - {name: cache-1, role: replica, ready: true, offset: 1234}
  switchover: {from: cache-0, to: cache-1, reason: NodeCordoned, startedAt: ...}
  conditions:
    - {type: Ready, status: "True", reason: AllInstancesReady}
```

The resource also takes `backup`, `bootstrap`, and `replica`
([02-backups.md](02-backups.md), [03-adoption.md](03-adoption.md)), and
its status takes `image`, `rollout`, and `replica`
([04-upgrades.md](04-upgrades.md)). The conditions this milestone sets
are `Ready` (reasons `AllInstancesReady`, `InstancesNotReady`,
`SwitchoverInProgress`, `FailoverInProgress`, `QuorumNotReached`,
`NoPrimary`, and `ScalingDown`),
`SwitchoverFailed`, and `DataLost`.

`maxmemory` is 70% of `memory`. A snapshot or a full resync forks the
server, and the pages that change during the fork are copied, so the
container needs headroom above `maxmemory` or the kernel kills it.

`engine` and `storage` are immutable, enforced by the CRD. Changing the
engine would mean loading one engine's data files into the other, and a
StatefulSet's volume claims are fixed when it is made. `minReplicasToWrite`
must be less than `instances`, or the primary could never accept a write.

With `storage`, every instance runs with its append-only file on and
`appendfsync everysec`. Without it, snapshots and the append-only file
are off, and the data lives in memory and in the replicas.

## The objects

Every object is owned by the `Redis`, so deleting it deletes them, and
every name starts with the resource's name.

| Object | Name | Purpose |
|---|---|---|
| StatefulSet | `<name>` | the pods and their volume claims |
| Service | `<name>-rw` | the primary, for writes |
| Service | `<name>-ro` | the replicas, for reads |
| Service | `<name>-nodes` | headless, the StatefulSet's governing Service |
| Secret | `<name>-app` | `password`, `host`, `port`, `uri`, `ro-uri`, and with TLS `tls-port`, `tls-uri`, `tls-ro-uri` |
| ServiceAccount, Role, RoleBinding | `<name>` | what the instance managers may read and write |
| PodDisruptionBudget | `<name>-primary` | `minAvailable: 1` on the primary, when the StatefulSet has more than one replica; the operator deletes it when that drops to 1, because it would block every drain of the last pod's node |
| PodDisruptionBudget | `<name>-replicas` | `minAvailable` of the StatefulSet's replicas less 2 on the replicas, never below 0, so one may go at a time; made for every `Redis`, including one instance. The StatefulSet's replicas are `instances` except during a scale-down (see "Scaling") |
| Lease | `<name>-primary` | held by the primary's instance manager |
| Certificate | `<name>-tls` | with `tls.issuerRef` only, for cert-manager; see [11-tls.md](11-tls.md) |

Each pod carries the label `redis.guid.foo/cluster` with the resource's
name. The operator writes the label `redis.guid.foo/role` on each pod,
from the Lease and `targetPrimary`: `primary` on the holder while it is
also the target, `replica` on the others. During a switchover or a
failover no pod is `primary`, so `<name>-rw` has no endpoint and a
client's connect fails until the new primary holds the Lease. The
Services and the budgets select on it. The operator writes the labels
after the status, so a decision that did not land moves no label.

The server listens on the pod's IP and on 127.0.0.1, so `redis-cli` in
the container reaches it without `-h`.

Pods carry a required anti-affinity on `kubernetes.io/hostname`, so no
two instances share a machine.

## Timings

| Setting | Value | Why |
|---|---|---|
| Lease duration | 15 s | CNPG's and client-go's default |
| Renew deadline | 10 s | a primary fences itself before its Lease can expire |
| Renew period | 3 s | each renewal is a write to the API server, and the renew deadline still holds three |
| Operator poll of `/status` | 1 s | each Redis has its own poller, apart from the passes; a change in a report, or a target whose silence reaches the threshold, starts a pass |
| Failure threshold | 6 s | how long the target's manager may miss informative polls before a failover starts, counted from the first one it missed; a poll is informative when the operator's context was live and at least one manager answered it |
| Leaderless threshold | 21 s | the Lease has had no holder for this long after a primary held it, which is longer than a lease duration because a new target waits out the old Lease |
| Detach wait | 5 s | how long a failover waits for every replica to detach before it names the next primary |
| Switchover timeout | 10 s | the `FAILOVER ... TIMEOUT` the primary runs |
| Switchover deadline | 30 s | the operator gives up a switchover after this, and tries again after a 30 s backoff |
| Manager step | 1 s | how often an instance manager reads the decision and the Lease |
| Pause gap | 2 s | a manager whose watch records no time for this long was paused, and serves no report until it steps again |
| `min-replicas-max-lag` | 10 s | |
| Termination grace | 30 s | a deleted primary waits up to 20 s for its switchover |
| Route settle | 5 s | how long a primary that steps down waits, after its pod lost the primary label, for kube-proxy to stop sending it new connections |
| Demotion hold | 30 s | the longest a primary that steps down holds writes waiting for the label to leave its pod; the server's own pause limit is twice this plus the switchover timeout, for a manager that dies mid-step |

## Failover, step by step

1. A failover starts when the target primary's instance manager has
   missed the operator's informative polls of `/status` for the failure
   threshold, when the Lease has had no holder for the leaderless
   threshold, or when the target answers that it restarted with no
   data and cannot take the Lease. A poll that no manager answered says nothing about the
   primary, because the operator's own network or a NetworkPolicy on
   the status port looks the same, so it counts toward no silence. The
   operator logs once that no manager answered, naming the status port.
   A pass that waits on the API server after it polls measures every
   report's age at the time of the poll, and a pass that runs after the
   operator lost its Lease decides nothing.
2. It writes `targetPrimary: pending`. Every instance manager that sees
   it detaches its Redis, so no replica keeps following an old primary
   that might still accept writes, and their offsets stop moving.
3. After every reachable instance reports that it detached, or after 5
   seconds, and once enough instances detached with their data to hold
   every confirmed write ("The failover quorum" below), the operator
   writes the reachable instance that holds data and is not stopping,
   and has the highest offset, as `targetPrimary`. Ties go to the
   lowest ordinal. If every instance answers and none
   holds data, it writes instance 0 and sets the condition `DataLost`.
4. That replica's instance manager takes the Lease once it is empty, or
   once its renew time has not changed for the lease duration, then runs
   `REPLICAOF NO ONE`.
5. The operator moves the role labels to the new holder. The other
   instances follow the holder.

A `Redis` of one instance has no other instance to fail over to. Its
silence, as while its pod restarts, starts no failover, and the
instance comes back as the target and takes its Lease again if it kept
its data on a volume. An instance with no volume restarts empty,
releases the Lease, and reports that it cannot take it, which starts a
failover that names the same instance again with `DataLost` set, as
when every instance of a larger `Redis` restarts empty. A `Redis` that
replicates loses nothing that way, because its instance 0 copies the
source again, so it sets no `DataLost`. A single instance whose pod is
deleted stops at once, because no switchover can come.

A primary that is alive when the failover starts steps down as in
"Closing a demoted primary's clients" below, then releases the Lease.
Its replicas detached first, so it refuses writes with `NOREPLICAS`
while it waits. If the operator names the next primary before the old
one has stepped down, the old one still detaches rather than run
`FAILOVER`, because its replicas detached and may not reach it at all,
as when a partition cuts it off from its peers but not from the API
server. The instance manager tells the two apart by `status.switchover`,
which only a switchover sets.

## The failover quorum

A failover promotes the instance with the highest offset among the
instances it reached. Redis replicates asynchronously, so an instance
it did not reach may hold a write that the promoted one lacks. The
failover therefore names the next primary only once it has reached
enough instances that one of them must hold every confirmed write.

Let `N` be the number of instances: the StatefulSet's replicas, which
are `spec.instances` except while a scale-down keeps more (see
"Scaling"), or the number of pods while a scale-down has not yet
removed the extra ones, because those pods could have acknowledged a
write too. Let `n` be the larger
of 1 and `status.minReplicasToWrite`, the value the primary runs with.
A write that a client confirmed with `WAIT n` is on the old primary and
on at least `n` of the other `N - 1` instances, so at most `N - 1 - n`
of the others lack it. Any `N - n` instances therefore include one that
holds the write, and the highest offset among them is at least the
write's offset.

| `instances` | `minReplicasToWrite` | `n` | instances the failover must reach |
|---|---|---|---|
| 2 | 1 | 1 | 1 |
| 3 | 1 | 1 | 2 |
| 3 | 2 | 2 | 1 |
| 5 | 1 | 1 | 4 |
| 5 | 2 | 2 | 3 |

An instance counts toward the `N - n` only when its manager answered
within the last two polls, it reports `detached`, it holds data, and it is not
stopping. A detached server no longer follows the old primary, so the
offset it reports is final. A replica that still follows could take
more writes after it reported. An instance that restarted with no data
lost what it acknowledged, and a stopping instance cannot be named.
Without storage, an instance holds no data after its container
restarts until its link to a primary comes up. A backup's `BGSAVE` and
a replica's sync each leave a snapshot in its data directory, and that
snapshot can be older than writes it acknowledged, so the manager
deletes it before the server starts, and the server starts with no
keys. A failover that starts before
such an instance syncs has lost two instances, and it waits for the
old primary.
The old primary counts like any other instance once it reports
`detached`.

With storage and `whenScaled: Retain`, a scale-up brings an ordinal
that a scale-down removed back on the volume it left, at the offset it
had then. That offset says nothing of the writes the primary took
since, so a failover that counted such instances could reach its quorum
on them alone and promote one, and the old primary would discard its
newer writes in its full sync when it returns. The operator therefore
writes each pod beyond `instances` to `status.retiredInstances`, as
`Retiring`, and the StatefulSet shrinks only once the record has
landed, so a crash between the two loses no name. The holder and the
target are never recorded, since the StatefulSet keeps their pods until
the `ScaleDown` switchover moves the role off them. A `Retiring` pod
still runs on current data, so a failover counts and may name it as any
other, and a scale-down raised back before the StatefulSet shrank
drops its `Retiring` entries. An entry turns `Gone` once the
StatefulSet's scale, as the pass read it or as it applies it, is at or
below the entry's ordinal, so a shrink whose status write failed still
turns its entries `Gone` on the next pass, after a restart too, before
a raised `instances` could pass them off as never having left. A failover neither counts
a `Gone` instance that a scale-up brought back toward the `N - n` nor
names it, and the operator drops the entry once the instance's report
shows its link to a primary up, or shows it holding the Lease as
primary, and does not show it stopping. The status write states the list even when it is empty, since
a merge patch keeps a field it leaves out. The check reads only the role,
link, and Lease that every instance manager reports, so it does not
depend on the manager's version. An instance that restarts on its
volume for any other reason, after a crash, a node reboot, an image
roll, or a power loss, is not recorded and counts as before: a write
it acknowledged is still on it. A scale to zero that the operator did
not make, such as by a script that stops it first, records nothing, so
the cold start that follows takes the Lease on `targetPrimary`'s data
as any other does. A failover that finds too few instances other than
`Gone` ones waits with `QuorumNotReached`, and its message counts the
`Gone` ones. Forcing it prefers an instance that is not `Gone`, and
names a `Gone` one only when no other answers with data, with a
`FailoverForced` Event that says so.

The guarantee covers a write confirmed with `WAIT n` for an `n` of at
least `minReplicasToWrite`, and at least 1. A write confirmed with a
smaller `n`, or never confirmed, has no such guarantee.
`min-replicas-to-write` makes the primary refuse a write while too few
replicas are connected, but a write it accepted can still be on no
replica when the primary fails.

### Waiting for the quorum

The failover waits for the detach first, as step 3 says. If fewer than
`N - n` instances count once that wait is over, it keeps
`targetPrimary: pending`, sets `Ready` to False with the reason
`QuorumNotReached`, logs the fault once, and checks again on every
pass. The message says how many instances counted, how many the
failover needs, and how to force it. The condition's transition posts
a Warning Event. An instance that comes back, the old primary
included, counts once it reports `detached` with its data, and the
failover then names the highest offset among them.

The quorum costs availability. With three instances and
`minReplicasToWrite: 1`, losing the primary and one replica at once
leaves the Redis with no primary until one of them returns. Without the
quorum, the operator would promote the remaining replica, which may
lack writes that clients were told are safe, and the old primary would
discard those writes when it rejoins as a replica of the new one.

### Forcing a failover

When a person knows that the instances the failover cannot reach will
not come back with their data, such as a node that is gone with its
volume, they let the failover go on without the quorum:

```sh
kubectl annotate redis cache redis.guid.foo/failover-without-quorum=true
```

The failover then names the reachable instance with data and the
highest offset, preferring one not listed as `Gone` in
`status.retiredInstances`, posts
the Warning Event `FailoverForced` with how many instances it reached, and removes the annotation once its decision
lands. A write that only the missing instances held is lost. Only the
value `true` forces a failover.

This is an annotation and not a spec field because forcing is a
decision about one failover, made during an incident by a person who
judged the missing instances lost. A spec field would make every later
failover unsafe, and in a repository that applies the spec, it would
stay set after the incident. The operator removes the annotation, so it
cannot outlast the failover it was set for, and the operator needs
`patch` on `redis` to remove it. An annotation set before a failover
starts applies to the next failover.

### A partitioned primary that its clients still reach

A partition can cut the primary off from its replicas, the operator,
and the API server, and leave its clients' path to it open. Two
mechanisms stop it from accepting writes:

- Its server: with `min-replicas-to-write`, it refuses writes with
  `NOREPLICAS` once fewer replicas than that have acknowledged within
  `min-replicas-max-lag`. A replica acknowledges every second, and the
  server recounts its replicas every second, so it refuses no later
  than `min-replicas-max-lag` and two seconds after the cut. A replica that detaches for the failover closes its
  link, and the primary stops counting it at once.
- Its instance manager: once it has not renewed the Lease for the renew
  deadline and a peer is unreachable or names another target, it fences
  the server with `REPLICAOF` an unreachable address.

So a partitioned primary accepts writes for at most
`min-replicas-max-lag` and two seconds after it loses its replicas, and no
replica acknowledges a write in that window, so `WAIT n` returns less
than `n` for each one. A client that confirms its writes counts them as
unconfirmed, and they are lost when the old primary rejoins as a
replica. The next primary takes the Lease only after the old holder's
renew time has stood still for the lease duration, which is longer than
that window, so the two never accept writes at the same time. With
`minReplicasToWrite: 0`, only the fence stops the old primary, within
the renew deadline and a step.

The operator takes the role label off the old primary when the failover
starts, so a new connection through `<name>-rw` stops reaching it. A
connection that a client opened before keeps reaching it until the
server refuses its writes or the fence closes it.

## Switchover, step by step

A switchover starts when the primary's node is cordoned, when a pod
asks for one because it is being deleted, or when the operator rolls a
spec change.

1. The operator picks a ready replica on a schedulable node that
   follows the primary with its link up, preferring the highest offset
   and then the lowest ordinal, and writes it as `targetPrimary`, with
   `status.switchover` saying why: `NodeCordoned`, `PodDeleted`, or
   `Rollout`. A rollout switches only to a replica on the updated
   revision. With no such replica, the operator logs the fault and tries
   again on the next pass.
2. The operator takes the `primary` label off the old primary in the
   same pass. The primary's instance manager pauses its writes, waits for
   the label to leave its pod and for the route settle, closes its
   clients, runs `FAILOVER TO <ip> 6379 TIMEOUT 10000`, waits until its
   Redis reports the replica role, closes its clients again, and
   releases the Lease. "Closing a demoted primary's clients" gives why.
3. The new primary takes the empty Lease. It is already a master,
   because `FAILOVER` promoted it. The old primary is already its
   replica, and keeps that link while the Lease is empty instead of
   detaching, because the new primary counts it toward
   `min-replicas-to-write` and would refuse writes with `NOREPLICAS`
   without it.
4. If the Lease holder has not changed 30 seconds after the switchover
   started, the operator writes the old primary back as `targetPrimary`
   and sets the condition `SwitchoverFailed`. It tries again after a
   30-second backoff.

## Closing a demoted primary's clients

A primary that becomes a replica keeps its clients' connections, and
the next write on one fails with `READONLY`. Clients such as redis-py
raise that as an application error instead of reconnecting, so a
switchover would crash their workers. Redis Sentinel closes the
clients of an instance it demotes, with `CLIENT KILL TYPE normal` and
`TYPE pubsub`, and the instance manager does the same. Its clients
reconnect through `<name>-rw`, which follows the role label, so the
order of the steps decides where they land:

1. The operator takes the `primary` label off the holder as soon as
   `targetPrimary` names another instance or `pending`.
2. The holder's instance manager sends `CLIENT PAUSE <ms> WRITE`. A
   primary holds a paused write instead of refusing it. A replica
   refuses every write with `READONLY`, paused or not, which is why the
   pause has to start while the server is still primary.
3. It waits until it reads its own pod without the `primary` label,
   and then for the route settle, the time kube-proxy takes to stop
   sending new connections to the pod. It waits no longer than the
   demotion hold.
4. It closes every normal and pub/sub client. A held write ends with
   a closed connection, which clients retry, and the reconnect finds no
   endpoint until the new primary holds the Lease.
5. It changes the role, with `FAILOVER` or `REPLICAOF`, then closes the
   clients again in the same `MULTI` as `CLIENT UNPAUSE`, so no held
   write runs on the replica between the two.

If `FAILOVER` aborts, the server is still primary, and the manager ends
the pause. The replication links are clients of other types, and the
manager skips its own connection. A replica's clients, which reach it
through `<name>-ro`, are never closed in steady state.

A primary that fences itself, or that finds another instance holding
the Lease, as one does when it comes back from a freeze or a partition,
takes the same steps before its `REPLICAOF`. Its server stays a paused
primary until routing has moved, which is as safe as a replica: it
takes no write while paused, and once its replicas are gone,
`min-replicas-to-write` refuses a write with `NOREPLICAS` before the
pause holds it. A manager that cannot read its pod, such as one that
fenced itself because the API server is unreachable, cannot tell when
the label moves, so it waits the demotion hold before it closes the
clients and changes the role. No client that reaches a primary as it
steps down is answered `READONLY`.

A manager that comes back from a freeze answers HTTP before its next
step, and its last report still says what was true before the freeze,
such as a ready primary that holds the Lease. A watch in the manager
runs beside the step loop and records the time every quarter of the
pause gap; a gap longer than that between two records is a pause.
Until a step that started after the pause replaces the report, `/ready`
and `/status` answer 503, so the pod is not ready and the operator and
the peers take the instance as one that did not answer. A slow step is
not a pause, because the watch keeps running through it, so a primary
that waits on an unreachable API server stays ready.

A primary whose pod is deleted steps down in the same way and then
stops its server, which closes the remaining connections.

## Scaling

The StatefulSet removes the highest ordinals first, so lowering
`instances` would delete a primary whose ordinal is at or beyond the new
count. The operator keeps the StatefulSet's replicas at the largest of
`instances`, the holder's ordinal plus one, and the target's ordinal
plus one. When the holder's ordinal is at or beyond `instances`, it
starts a switchover with reason `ScaleDown` to the most caught-up
replica whose ordinal stays. A switchover for any reason picks only
such a replica. Once that replica holds the Lease, the StatefulSet
shrinks. While there are more pods than `instances`, `Ready` has
reason `ScalingDown`. Shrinking to one instance deletes
`<name>-primary`.

The StatefulSet never shrinks while the primary is not settled: while
a failover is pending, while no instance holds the Lease, or while the
holder is not the target, as during a switchover. In those states the
operator also keeps the replicas at least at the StatefulSet's current
`spec.replicas`. A write confirmed with `WAIT` is on the primary and on
some replicas, and while the primary is not settled, an instance beyond
the new count may be the one that holds it. A failover in that time
reaches and may name any of the StatefulSet's pods, and its quorum
counts them all. When it names one beyond `instances`, the target keeps
that pod, and once it holds the Lease the `ScaleDown` switchover moves
the role to an instance that stays, and the StatefulSet shrinks after
that. While the operator holds a scale-down this way, the `Ready`
message ends with `The StatefulSet keeps its <n> pods until the next
primary holds the lease, then scales down to <instances>`, after the
message of whatever reason the condition has. The hold changes no
reason, so it posts no Event of its own.

The two budgets count the StatefulSet's replicas, not `instances`:
`<name>-replicas` keeps all but one replica of them, and
`<name>-primary` exists while there is more than one. So a drain
during a held scale-down still evicts one replica at a time.

The StatefulSet's `persistentVolumeClaimRetentionPolicy` is
`whenScaled: Retain` and `whenDeleted: Retain`, unless
`spec.storage.whenScaled` is `Delete`. A removed instance keeps its
volume. A later scale-up brings that instance back on its old volume,
at the offset it had when it was removed, and while it is in
`status.retiredInstances` as `Gone` it counts toward no failover ("The failover
quorum"), so its stale data risks no write a client confirmed. With
`Delete` or without storage, the operator records nothing, since a
returning instance starts empty and counts toward nothing anyway. `Delete` would make anything that
scales the StatefulSet to zero, such as a maintenance script that stops
the operator first, delete every volume and, with a `Delete` reclaim
policy, the data, so `Delete` is only for reclaiming the volumes after
a scale-down that is meant to last. The policy may
change on a StatefulSet that exists, and it is not part of the pod
template, so changing it rolls no pod. The operator reads no
PersistentVolumeClaim, so it does not report the claims a scale-down
leaves; `skills/declare-a-redis` says how to find and delete them.
Deleting the `Redis` leaves every volume.

The default `minReplicasToWrite` is 0 for one instance and 1 for more,
so scaling a single instance up would make its primary refuse every
write with `NOREPLICAS` until the first new replica synced. The operator
writes the value the primary runs with to `status.minReplicasToWrite`,
and the instance managers read it there, or the spec's before the
operator has written one. A new `Redis` starts at the spec's value.
When the spec's value rises, the operator raises the status value only
as far as the primary's own count of replicas that finished their sync,
which its instance manager reports as `syncedReplicas` from `INFO
replication`. A replica's report would not do: an instance that a
scale-down removed leaves a report behind for a moment, and a scale-up
right after brings its name back. Once raised, it stays when
replicas go away, because then the refusal is the guarantee. When the
spec's value falls, the status value falls at once.

## Rolling a change

The StatefulSet uses `OnDelete`, so a change to the pod template changes
no pod by itself. The operator deletes the replicas that run an old
revision one at a time, highest ordinal first, each after every pod is
ready again. A replica that is down on an old revision is deleted at
once, without waiting. Then it switches over to an updated replica, and
then it deletes the old primary. A `Redis` of one instance has no
replica to switch to, so the operator deletes its only pod. Nothing
rolls while a failover or switchover runs, while the Lease has no
holder, or while the StatefulSet has fewer pods than `instances`.

## Testing (from `00-design.md`)

Tests run against real servers and fakes of real servers, never mocks:
real `redis-server` and `valkey-server` processes for the RESP client
and the instance manager, a fake Kubernetes API server for the operator,
and `httptest` servers that serve an instance manager's `/status`.

The end-to-end suite (`make e2e`) runs a k3s cluster of four nodes in
Docker, in CI, against each engine. Its chaos tests kill the primary,
stop the operator and kill the primary, drain the primary's node, freeze
the primary's processes for longer than the lease duration, and
partition the primary from the API server and its peers, while a writer
confirms each write with `WAIT 1`. Each test checks that the counter is
at least the highest confirmed value and that the writer confirms new
writes again. No test yet checks that two instances never accepted
writes at once.

## Tests

- **Unit, with real servers:** the RESP client and the instance manager
  against real `redis-server` and `valkey-server` processes, including
  `FAILOVER` between two of them, ACL users set on every instance and
  kept across a switchover, a password and rules changed and a user
  removed with no restart, replication and `FAILOVER` over TLS with a
  CA and certificates the tests make, the plaintext port closing and
  opening with the pods' TLS, an instance without TLS beside ones with
  it, and a certificate and CA rotated with no restart.
- **Unit, with fakes:** the operator against the fake API server, with
  `httptest` servers in place of the instance managers. It covers each
  step of failover, switchover, and rolling, and each fault in them,
  and the failover quorum for each count of instances and
  `minReplicasToWrite` in its table, with the annotation that forces it.
  It also covers the Certificate for an issuer, its deletion when `tls`
  moves to a Secret, a missing cert-manager failing only the
  Certificate, the Role granting the users' and the certificate's
  Secrets, and the connection Secret's addresses following `tls` while
  its password stays.
- **End to end, in CI:** a k3s cluster in Docker with one server and
  three agents, both engines, and a writer that confirms each `INCR`
  with `WAIT 1` and records what it confirmed. The scenarios: delete the
  primary pod; drain the primary's node; stop the operator and delete
  the primary; freeze the primary's processes for 30 seconds; drop all
  traffic to and from the primary's pod until a new primary takes over
  and for 15 seconds more; drop the same traffic except the writer's,
  so its clients still reach the old primary, which must refuse a
  write sent to its pod IP with `NOREPLICAS` or `READONLY` within 25
  seconds of the cut; change `memory` and let the operator roll it;
  scale from three instances to one while the primary is not instance
  0, and back to three; delete the pod of a one-instance `Redis` with no
  volume, which must come back empty with `DataLost`, and of one with a
  volume, which must keep its data; and read each instance's exporter
  through the API server's pod proxy, which must report `redis_up 1`
  and the role the pod's label names, before and after
  `spec.metrics.checkSingleKeys` rolls the pods, after which the
  primary's exporter must report the writer's key; declare an ACL user
  from a Secret, which must write its own keys and be refused another's
  and `CONFIG` on every instance, before and after its primary's pod is
  deleted, take a rotated password with no pod restart, and be gone
  once the spec drops it; and run a second `Redis` of two instances
  with TLS from a Secret the test makes, whose plaintext port must
  close, whose replica must follow over TLS before and after its
  primary's pod is deleted, whose exporters must read their servers
  over TLS, and which must load a rotated certificate with no pod
  restart. cert-manager does not run in the test cluster, so the
  Certificate from an issuer is tested against the fake API server
  only. A second writer
  keeps one connection through `<name>-rw` for as long as the server
  keeps it, as an application's client does. A scenario ends only
  once the Redis is `Ready` and each instance manager's own report,
  read through the API server's pod proxy, shows the primary streaming
  to every other instance, so the next scenario breaks one instance of
  a Redis whose replicas all hold the data, which is what the quorum
  tolerates. After each scenario, the test checks that the counter is
  at least the highest confirmed value, that the writer confirms new
  writes, and that the held connection was never answered `READONLY`.
  Scaling up must also draw no `NOREPLICAS`. It does not check that the
  Lease never had two holders.
