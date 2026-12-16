---
name: troubleshoot
description: "Diagnose a Redis resource from its conditions, its Events, status.instances, the operator's log, and the instance managers' logs; run redis-cli inside a pod; move the primary off a pod with the redis.guid.foo/switchover-requested annotation; work through drains, PodDisruptionBudgets, failovers, and a Backup stuck Running; and act on the monitoring component's alerts. Use when a Redis is not Ready, when a redis-operator or Redis alert fires, a client gets READONLY or NOREPLICAS, a drain hangs, or the primary will not move."
---

Before the first command, run `kubectl config current-context` and confirm that it names the cluster the person means.

# Troubleshoot a Redis

Read a `Redis` in this order:

1. the `Ready` condition, then the other conditions,
2. the Events,
3. `status.instances`,
4. the log of the operator's leader,
5. the log of the instance manager in the pod that the status names.

The examples use the `Redis` `cache` in the namespace `example`.

```sh
kubectl -n example get redis cache -o wide
kubectl -n example get redis cache -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
kubectl -n example get redis cache -o jsonpath='{range .status.instances[*]}{.name} {.role} ready={.ready}{"\n"}{end}'
kubectl -n example get pods -l redis.guid.foo/cluster=cache -L redis.guid.foo/role -o wide
```

## The conditions

| Type | Status | Reason | Meaning |
|---|---|---|---|
| `Ready` | True | `AllInstancesReady` | a primary holds the Lease and every instance is ready |
| `Ready` | True | `SwitchoverInProgress` | a planned switchover is moving the primary. `status.switchover` gives from, to, and why |
| `Ready` | True | `ScalingDown` | the operator is removing the pods beyond `spec.instances` |
| `Ready` | False | `InstancesNotReady` | fewer instances are ready than `spec.instances` |
| `Ready` | False | `NoPrimary` | no instance holds the Lease `cache-primary` |
| `Ready` | False | `FailoverInProgress` | the primary failed and the operator is choosing the next one. `status.targetPrimary` is `pending` |
| `Ready` | False | `QuorumNotReached` | a failover waits for enough instances to detach with their data. See [A failover](#a-failover) |
| `SwitchoverFailed` | True | `Timeout` | the target did not take the primary role within 30 seconds. The old primary stays, and the operator tries again after 30 seconds |
| `SwitchoverFailed` | False | `Started` | the normal state after a switchover starts |
| `DataLost` | True | `AllInstancesEmpty` | every instance restarted with no data, so the data set started empty on instance 0. A `Redis` without storage sets it each time all its pods restart. With one instance, that is each restart of its pod |
| `RolloutFailed` | True | `CanaryFailed` | a new image failed on the canary and was rolled back. See [A canary that fails](../upgrade/SKILL.md#a-canary-that-fails) |
| `RolloutFailed` | False | `Completed`, `Reverted` | the last rollout finished, or `spec.image` went back |
| `SourceReachable` | True/False | `Reachable`, `Unreachable` | replica mode only: whether the operator reaches the source |
| `Adopted` | True/False | `Promoted`, `TakingWrites`, `AlreadyPrimary`, `CatchUpTimedOut`, `PauseRefused`, `SourceRefused`, `SourceUnreachableFromOperator`, `PasswordUnreadable` | replica mode. See the [`adopt-an-existing-redis`](../adopt-an-existing-redis/SKILL.md) skill |

`DataLost` stays `True` once set, even after clients write new data.
It records that the data set started again empty.

A `Ready` message that ends with `The StatefulSet keeps its 3 pods
until the next primary holds the lease, then scales down to 1` means
`spec.instances` was lowered while the primary was unsettled. The
reason names the failover, switchover, or Lease with no holder that the
`Redis` waits on. The scale-down continues by itself once the next
primary holds the Lease. A message that ends with `then scales up to 5`
is the same wait for a scale-up. [Scale](../declare-a-redis/SKILL.md#scale)
in the `declare-a-redis` skill says why the pods stay.

A `ScalingDown` reason that lasts more than a few seconds with no other
message means the operator waits for the removed replicas to detach, or
for the remaining replicas to reach their offsets.
[redis_exporter](https://github.com/oliver006/redis_exporter)'s
`redis_master_repl_offset` gives each instance's offset. A remaining
replica that is not linked to the primary blocks the scale-down until
it links.

When a `ScalingDown` message says the holder's `pod is not ready or its
manager did not answer as primary`, the instance that holds the Lease
may have died. The pods stay until it answers again or a failover names
the next primary.

## Events

The operator posts an Event for each condition transition and each
decision. `kubectl describe` shows the last hour of them, oldest first:

```sh
kubectl -n example describe redis cache
kubectl -n example get events --field-selector involvedObject.kind=Redis,involvedObject.name=cache
kubectl -n example get events --field-selector involvedObject.kind=Backup,involvedObject.name=nightly
```

| Reason | Type | Meaning |
|---|---|---|
| `FailoverStarted` | Warning | the primary failed. The message names it and says why |
| `PrimaryChosen` | Normal | a failover named the next primary, at the offset given |
| `FailoverForced` | Warning | the `redis.guid.foo/failover-without-quorum` annotation let a failover name the next primary without its quorum, or name an instance listed as `Gone` in `status.retiredInstances` |
| `AllInstancesEmpty` | Warning | every instance restarted with no data |
| `SwitchoverStarted` | Normal | a planned switchover, with its cause: `PodDeleted`, `NodeCordoned`, `ScaleDown`, or `Rollout` |
| `SwitchoverDone` | Normal | the new primary holds the Lease |
| `RolloutStarted`, `CanaryPromoted`, `RolloutCompleted`, `RolloutReverted` | Normal | the steps of an image rollout |
| `RollingInstance` | Normal | the operator deleted a pod so it starts on the new revision |
| `CanaryRolledBack` | Warning | the canary failed on the new image and rolls back |
| `ReplicaModeStarted`, `PromotionStarted` | Normal | replica mode began, and a promotion paused the source |
| `BackupDeleted` | Normal | retention deleted a `Backup` |
| `Started`, `Completed`, `Failed` | Normal, Normal, Warning | on a `Backup` |
| `BackupCreated` | Normal | on a `ScheduledBackup`, a `Backup` made on its schedule |

Each condition transition also posts an Event with the condition's
reason. Its message is `<Type> is <Status>: <message>`, such as `Ready
is False: no instance holds the primary lease`. A transition to a bad
state is a Warning:

- `Ready` to False after the first primary, except to
  `InstancesNotReady`,
- `DataLost`, `SwitchoverFailed`, or `RolloutFailed` to True,
- `SourceReachable` or `Adopted` to False.

An Event that repeats shows once with a count, such as `(x5 over 3m)`.

The API server keeps an Event for an hour after its last write, so an
older decision is only in the operator's log. An Event that the
operator could not write is in its log too, as `events: writing the ...
Event`.

## status.instances

Each entry is what that pod's instance manager last reported:

| `role` | Meaning |
|---|---|
| `primary` | the server is a master. It is ready only while it holds the Lease |
| `replica` | the server follows another. It is ready only while its replication link is up |
| `detached` | the server replicates from `192.0.2.1`, where nothing answers. It refuses writes and keeps its data. This happens during a failover, while no instance holds the Lease, or after it fenced itself |
| `starting` | the instance manager has not answered yet, or cannot reach its server |

The status has no replication offset, because the offset changes with
every write. redis_exporter's `redis_master_repl_offset` gives each
instance's offset. Its `redis_connected_slave_offset_bytes` on the
primary gives each replica's. A replica far behind the primary's offset
is still syncing or has a broken link.

`minReplicasToWrite`, on the primary's entry only, is the
`min-replicas-to-write` that its server runs with. It can differ from
`status.minReplicasToWrite` until the primary's instance manager runs
its next step. A replica that a scale-down removes waits to detach until the
instances that stay can meet this value.

An instance manager whose process was paused, by `SIGSTOP` or a frozen
node, answers `/status` and `/ready` with 503 until a step that started
after the pause finishes. Until then its pod is not ready, and the
operator counts it as not answering.

## Logs

The operator's leader holds the Lease `redis-operator` in the
operator's namespace. The part of the holder before the underscore is
the pod name:

```sh
leader=$(kubectl -n redis-operator get lease redis-operator -o jsonpath='{.spec.holderIdentity}' | cut -d_ -f1)
kubectl -n redis-operator logs "$leader" | grep 'redis example/cache'
```

The operator logs, with detail, each decision that it also posts as an
Event: a failover and why, the next primary and its offset, each
switchover and its reason, each pod it rolls, and each backup. It logs
a failover or a switchover only after the status write that records it
succeeds, so a pass whose write failed logs none. A fault that repeats on
every pass is logged once.

Each pod's instance manager logs to the `redis` container, beside the
server's own log:

```sh
kubectl -n example logs cache-0 -c redis
kubectl -n example logs cache-0 -c redis --previous   # after a restart
```

It logs each role change: `took the primary lease`, `primary`,
`following cache-1`, `holding writes until the primary label is off
this pod`, `handing the primary role to cache-1`, `stepping down, a
failover is pending`, `stepping down, a failover named cache-1`, and
`fencing`. `disconnecting the clients of the demoted primary: <error>`
means that closing the old primary's clients failed.

## Run redis-cli in a pod

The `redis` container has the server's own tools, and the password in
the variable `REDIS_PASSWORD`.
[`redis-cli`](https://redis.io/docs/latest/develop/tools/cli/) reads
`REDISCLI_AUTH` instead, so the command sets `REDISCLI_AUTH` from
`REDIS_PASSWORD`. Single-quote the command so the variable expands
inside the pod:

```sh
kubectl -n example exec cache-0 -c redis -- sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli INFO replication'
```

With `engine: valkey`, use
[`valkey-cli`](https://valkey.io/topics/cli/), which reads
`REDISCLI_AUTH` too. The server listens on 127.0.0.1 and on the pod's
IP. Release 2026.11.01-001 is the exception: it listens only on the
pod's IP. On that release, add `-h "$POD_IP"`.

`INFO replication` shows `role`, `master_host`, `master_link_status`,
and `master_repl_offset`. An instance whose `master_host` is
`192.0.2.1` is detached. That address is reserved for documentation,
and nothing answers there.

With `spec.tls` and port 6379 closed, connect over TLS on 6380. The
instance manager keeps the certificate's files in `/manager/tls/`:

```sh
kubectl -n example exec cache-0 -c redis -- sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli --tls --cacert /manager/tls/ca.crt -h 127.0.0.1 -p 6380 INFO replication'
```

A certificate from the operator's `Certificate` names `127.0.0.1`. A
certificate from your own `Secret` may not. Then add `--insecure`,
which is safe on the pod's own loopback.

## A client cannot authenticate, or gets NOPERM

`WRONGPASS` for a user in `spec.users` means the server does not have
that user, or has another password for it. `NOPERM` means the user's
`rules` do not allow the command or the key. Read the users on a
server:

```sh
kubectl -n example exec cache-0 -c redis -- sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli ACL LIST'
```

The instance manager logs `set user app` each time it sets a user, and
`deleted user app` when one leaves the spec. When it cannot set a user,
it logs why once and leaves the user as it was, or absent:

| Log line | Cause |
|---|---|
| `cannot set user app: reading secret app-user: not found` | the `Secret` does not exist in the `Redis`'s namespace |
| `cannot set user app: secret app-user has no key password` | the `Secret` has no key named in `password.key` |
| `cannot set user app: the password is empty` | the key is there but empty |
| `cannot set user app: ERR Error in ACL SETUSER modifier ...` | the server refused a rule, such as a command that does not exist |
| `cannot set user app: ... forbidden` | the instance managers' `Role` does not grant the `Secret` yet. The operator adds it on its next pass |

A password changed in its `Secret` applies within about 10 seconds, and
only new connections need it. The default user's password in
`cache-app` never changes, and no user's rules change the default user.

## TLS connections fail

| Symptom | Cause |
|---|---|
| Pods stay `Running` but not ready, and the `redis` container logs `waiting for the TLS certificate: reading secret cache-tls: not found` | the certificate's `Secret` does not exist yet. [cert-manager](https://cert-manager.io/) has not issued it, or `spec.tls.secret` names a `Secret` that is missing |
| `waiting for the TLS certificate: secret cache-tls has no ca.crt` | the `Secret` has no `ca.crt`. An issuer that writes none, such as some [ACME](https://datatracker.ietf.org/doc/html/rfc8555) issuers, cannot serve a `Redis` |
| `keeping the loaded TLS certificate: ...` | the `Secret` changed to something the manager cannot load. The server keeps serving the last good certificate |
| the operator logs `...; is cert-manager installed?` | the API server has no `Certificate` resource. Install cert-manager, or use `spec.tls.secret` |
| a client's handshake fails with `protocol version`, `no protocols available`, or `wrong version number` | the client has no TLS 1.3, and the servers accept only 1.3. Update the client, or set `spec.tls.minVersion: "1.2"` |
| a client gets `Connection refused` on 6379 | `plaintext` is `false` and every pod serves TLS, so 6379 is closed. Use `tls-uri` from `cache-app` |
| a client reports a certificate it cannot verify | the client does not trust the issuer's CA, or dials a name the certificate does not cover. Read the names with `openssl x509 -noout -text` on `tls.crt` |
| a replica's `master_link_status` stays `down` on port 6380 | the replica cannot verify the primary's certificate against its `ca.crt`. Both must come from one CA |

Read the certificate that cert-manager issued:

```sh
kubectl -n example get certificate cache-tls
kubectl -n example describe certificate cache-tls
```

The instance manager logs `loaded a new TLS certificate` each time a
renewed certificate loads. It logs `closed the plaintext port; every
instance serves TLS` when port 6379 closes, and `serving plaintext on
6379` when it opens.

## A client gets a closed or refused connection, or READONLY

A pod has the label `redis.guid.foo/role: primary` only while it
holds the Lease and is `status.targetPrimary`. When the operator names
another primary or starts a failover, it takes the label off the old
primary's pod at once. `cache-rw` then has no endpoint, and new
connections are refused until the new primary takes the Lease.

In a planned switchover, the old primary takes these steps in order:

1. It pauses its clients' writes while it is still primary.
2. It waits until its pod has lost the label, and 5 seconds more for
   the route to settle.
3. It closes its normal and pub/sub client connections.
4. It runs [`FAILOVER`](https://redis.io/docs/latest/commands/failover/).
5. It closes them again as it ends the pause.

It holds the writes for at most 30 seconds. A held write ends with a
closed connection, not `READONLY`.

A primary that fenced itself, or found another instance holding the
Lease, takes the same steps. Until it closes its clients, a write gets
`NOREPLICAS` when its replicas are gone, and is held otherwise. A
primary that cannot reach the API server cannot read its pod's labels.
It delays writes for the full 30 seconds before it closes its clients.

A client must reconnect after a closed connection, and retry refused
connections for as long as a switchover lasts. A client that connects
to a pod's own address, not through `cache-rw`, gets `READONLY` from a
replica. Connect through `cache-rw`.

During adoption, `cache-rw` routes to a replica of the source, so
every write gets `READONLY` until the promotion.

## A client gets NOREPLICAS

With more than one instance, the primary runs with
`min-replicas-to-write`, 1 by default. It refuses writes when fewer
replicas than that have acknowledged it within 10 seconds. This stops a
primary cut off from its replicas from taking writes, even when its
instance manager is stalled. Check that the replicas are `ready` in
`status.instances`.

The value the primary runs with is `status.minReplicasToWrite`. After a
scale-up, the operator raises it only as replicas sync, and it does not
lower it when replicas go away. [Scale](../declare-a-redis/SKILL.md#scale)
in the `declare-a-redis` skill gives the rules. During a failover the
replicas detach first, so the old primary refuses writes with
`NOREPLICAS` while it steps down.

## Move the primary off a pod

Annotate the primary's pod. The operator switches over to the best
ready replica on a schedulable node, with the reason `PodDeleted`:

```sh
kubectl -n example annotate pod cache-0 redis.guid.foo/switchover-requested="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
```

The operator clears the annotation once the pod is a replica, so the
pod starts no second switchover when it becomes primary again later. When the
primary's pod is deleted, the instance manager sets the same annotation
itself. It keeps serving until the operator has moved the Lease, or for
20 seconds. A `Redis` of one instance has no replica to take the Lease,
so its deleted pod stops at once.

The other switchover reasons are `NodeCordoned`, `Rollout`, and
`ScaleDown`. When no replica qualifies, the operator logs `a switchover
off cache-0 is needed (...), and no replica is ready to take it`. A
replica qualifies when:

- it is ready and not being deleted,
- its node is not cordoned,
- it does not carry the annotation itself,
- it follows the primary with its link up,
- it is within `spec.instances` after a scale-down,
- for a rollout, it is on the new revision.

## Drains and PodDisruptionBudgets

- `cache-primary` keeps `minAvailable: 1` on the pod with the primary
  label when the `StatefulSet` has more than one pod. An eviction
  cannot take the primary.
- `cache-replicas` lets one replica go at a time. While no pod has the
  primary label, as during a failover, `cache-replicas` selects every
  pod, and it still lets only one pod go at a time.

When the primary's node is cordoned, the operator switches over to a
replica on another node, with the reason `NodeCordoned`. The old
primary then carries the replica label, and the drain evicts it.

A drain that waits on `cache-primary` means the switchover has not
happened. Look for the switchover in the operator's log, and for
`SwitchoverFailed`. The usual causes are that every replica is on a
cordoned node or not ready, or that the operator is not running.

With one instance there is no `cache-primary` budget. A drain evicts
the only pod, and the `Redis` serves nothing until it is back.

No two instances share a node, so a replica that cannot be placed after
a drain stays `Pending`. The `Redis` reports `InstancesNotReady` until
a node is free.

## A failover

The operator fails over in three cases:

- The primary's instance manager has missed the operator's polls for 6
  seconds, counted from the first poll it missed.
- No instance has held the Lease for 21 seconds.
- The target restarted with no data.

A missed poll counts only when another instance manager answered the
same poll. When the
operator reaches none of them, it cannot tell a dead primary from its
own network fault, so it starts no failover for silence.

A failover runs in this order:

1. The operator writes `targetPrimary: pending`, and every instance
   detaches.
2. Once every reachable instance reports detached, or after 5 seconds,
   the operator names the reachable instance with data and the highest
   offset. It waits for its quorum (below) first.
3. That instance takes the Lease once the old holder releases it, or
   once the Lease has gone 15 seconds without a renewal.

A failover takes about 20 seconds.

Replication is asynchronous, so writes that no replica acknowledged
before the failure can be lost. A write that a client confirmed with
[`WAIT n`](https://redis.io/docs/latest/commands/wait/) survives when
`n` is at least `status.minReplicasToWrite` and at least 1. Such a
write is on at least `n` replicas. The failover names the next primary
only after all but `n` of the instances have detached with their data,
because then at least one of them has that write. With three instances and the default
`minReplicasToWrite` of 1, that is two. So when the primary and one
replica fail at once, the failover waits for one of them to return.

`redis_operator_failovers_total` counts the failovers whose start the
operator wrote to the `Redis`'s status.

While it waits, `Ready` is False with the reason `QuorumNotReached`.
The message says how many instances detached and how many the failover
needs. Bring back the missing instances: a pod that is not running, a
node that is down, or a `NetworkPolicy` that keeps the operator from
port 9123.

An instance counts once it reports `detached` in `status.instances` and
holds data. The old primary counts too, once the operator reaches it
again.

- In a `Redis` without storage, an instance whose container restarted
  holds no data until it syncs with a primary. It shows `detached` and
  does not count. If it restarted just before the primary failed, the
  failover waits for the old primary.
- With storage, an instance restarted on its volume counts as soon as
  it reports `detached` with its data. The old primary counts the same
  way.
- An instance listed as `Gone` in `status.retiredInstances` does not
  count until it has followed a primary again. A scale-up brought it
  back on the claim that a scale-down left, so its data may lack writes
  the primary took while it was gone. The message says how many such
  instances there are.

If the missing instances will not come back with their data, such as
when a node is lost with its volume, force the failover. This loses any
write that only they held:

```sh
kubectl -n example annotate redis cache redis.guid.foo/failover-without-quorum=true
```

The operator names the reachable instance with the highest offset. It
names an instance listed as `Gone` in `status.retiredInstances` only
when no other instance answers with data. It posts `FailoverForced`,
which says so when it named a retired instance. Then it removes the
annotation, so the annotation covers one failover.

A partition can cut a primary off from its replicas but not from its
clients. That primary takes writes for about 12 seconds at most. Then
`min-replicas-to-write` refuses them with `NOREPLICAS`, or its instance
manager fences it. No replica acknowledges those writes, so `WAIT`
returns 0 for them, and the failover discards them.

A failover that stays `FailoverInProgress` means no reachable instance
holds data. Check that the pods run and that the operator reaches them
on port 9123. A `NetworkPolicy` that blocks the operator makes every
instance look silent, and the operator logs `no instance manager
answered on status port 9123` once for the `Redis`. See
[NetworkPolicies](../install/SKILL.md#networkpolicies) in the `install`
skill.

## A primary that fenced itself

A primary that cannot renew its Lease for 10 seconds asks its peers on
port 9123 which instance should be primary. If a peer cannot be
reached, or names another instance, the primary detaches its server and
closes its clients. Its log says `fencing`. If every peer agrees, only
the API server is down, and the primary keeps serving. A primary that
fences while the API server is reachable usually means its peers cannot
reach it on 9123.

## A Backup stuck Running

The operator marks a `Backup` `Failed` after an hour, or at once when
the instance taking it has lost its pod or its pod was recreated. [A
Backup that stays Running](../backups/SKILL.md#a-backup-that-stays-running)
in the `backups` skill gives the commands that read the instance's log
for the upload. That skill also covers the store, credentials, and
restore failures.

## Alerts

The [monitoring component](../install/SKILL.md#the-monitoring-component)
in `deploy/monitoring` adds these alerts. Each instance alert has
the labels `namespace`, `redis`, and `pod`. An alert's `summary` is the
same for every alert of its rule, so it can title a group of them, and
its `subject` annotation names the one it is about: the pod, as
`<namespace>/<pod>`, for an instance alert, and the `Redis`, as
`<namespace>/<redis>`, for `RedisNoPrimary` and `RedisReplicaLagging`.
The operator's own alerts have no subject. The `description` names
the rest.

**`RedisOperatorNoLeader`**: no operator replica has led for 5
minutes, or [Prometheus](https://prometheus.io/) scrapes none. Nothing
fails over, switches over, rolls, or backs up until one leads. Read
[The operator restarts or does
nothing](#the-operator-restarts-or-does-nothing). If the pods run and
one leads, Prometheus cannot reach port 9200. Check the `PodMonitor`
`redis-operator` and the NetworkPolicies.

**`RedisRepeatedFailovers`**: three or more failovers in an hour,
across every `Redis`. It fires at once, with no wait. A failover starts only for the causes in [A
failover](#a-failover), so some primary keeps dying or losing the
network. The operator's log names each one (`grep 'failing over'`).
Read the old primary's `redis` container log with `--previous` for an
OOM kill or a crash, and read its node's events.

**`RedisDown`**: for 5 minutes, the pod's exporter could not reach its
server (`redis_up` 0), or Prometheus could not scrape the exporter (`up`
0). With `redis_up` 0, the server is not running in a pod that is.
Read the `redis` container's log. With `up` 0, read the `metrics`
container's log, and check that a `NetworkPolicy` admits Prometheus on
port 9121.

```sh
kubectl -n example logs cache-1 -c metrics
```

**`RedisNoPrimary`**: for 3 minutes no pod of the `Redis` has had
`redis.guid.foo/role=primary`, so `cache-rw` has no endpoint and every
write fails. Read the `Ready` condition and `status.targetPrimary`. A
long `FailoverInProgress` means no reachable instance holds data, and
`QuorumNotReached` means too few instances answered. [A
failover](#a-failover) covers both. `NoPrimary` means no instance holds
the Lease.

**`RedisReplicationLinkDown`**: for 5 minutes an instance's
`redis_master_link_up` has been 0. The alert's `master_host` is the
address that the instance tries to follow. `192.0.2.1` means its
manager detached it and has not pointed it at a primary. Read that
pod's `redis` container log and `INFO replication`. In replica mode,
the alert on instance 0 means the source cannot be reached. See the
`SourceReachable` condition.

**`RedisReplicaLagging`**: for 5 minutes a replica has not
acknowledged the primary for 30 seconds. The alert's `pod` is the
primary, and `slave_ip` is the replica's pod IP. A replica that lags
does not count toward `minReplicasToWrite`, and a switchover does not
pick it. A replica in a full sync of a large data set lags until the
sync ends. Otherwise, check the replica's CPU and the network between
the two pods.

**`RedisMemoryNearMaxmemory`**: for 15 minutes an instance with
`maxmemoryPolicy: noeviction` has used more than 90% of `maxmemory`.
At `maxmemory` it refuses writes with `OOM`. Raise `spec.memory`, which
rolls the pods, or delete data. A `Redis` with an eviction policy does
not fire this alert, because a full cache evicts.

## The operator restarts or does nothing

```sh
kubectl -n redis-operator get pods -l app=redis-operator
kubectl -n redis-operator logs "$leader" --tail=50
```

The operator keeps no state of its own. A new leader starts from each
`Redis`'s status. When `redis_operator_reconcile_errors_total` rises, a
pass over some `Redis` fails, and the log says why, once. A missing
permission shows as a `403` in the log. The `ClusterRole` in
`deploy/rbac.yaml` lists what the operator needs.
