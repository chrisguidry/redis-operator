---
name: adopt-an-existing-redis
description: "Move the data of a Redis or Valkey that runs outside the operator into a new Redis resource with spec.replica: replicate from the old server, compare, stop the clients, promote with the source's writes paused, and move the clients to the -rw Service. Use when replacing a Bitnami chart, a Sentinel set, a VM, or any other Redis with one the operator runs, or when a promotion reports CatchUpTimedOut, PauseRefused, SourceRefused, SourceUnreachableFromOperator, or PasswordUnreadable."
---

Before the first command, run `kubectl config current-context` and confirm that it names the cluster the person means.

# Adopt an existing Redis

A new `Redis` with `spec.replica.enabled: true` replicates from a
[Redis](https://redis.io/) or [Valkey](https://valkey.io/) server
outside the operator while that source keeps serving. Setting
`enabled: false` promotes it. The operator pauses writes on the source,
waits until the new `Redis` has every write the source accepted, and
makes it the primary.

The steps below, in this order, lose no write. They adopt the `Service`
`old-redis` in the namespace `example` into a `Redis` named `cache`.

## Before you start

- The source must accept a replica connection from the Redis pods'
  network. The operator's pods must reach it too, to read its
  replication offset and send it
  [`CLIENT PAUSE`](https://redis.io/docs/latest/commands/client-pause/).
  A `NetworkPolicy` that blocks the operator stops the promotion.
- The new engine must read the source's
  [RDB](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
  format. Valkey reads Redis 7.2 and earlier. Redis 8 reads Valkey 7.2
  and earlier.
- A source that refuses `SYNC`, as some managed services do, cannot be
  adopted this way. Export an RDB to an object store instead, and
  restore it with `bootstrap.recovery.key`, as the
  [`backups`](../backups/SKILL.md#restore-into-a-new-redis) skill
  shows.
- The `Redis` must never have had a primary. On one that has, the
  operator sets `Adopted` to `False` with the reason `AlreadyPrimary`
  and does nothing else.
- Size `memory` so that 70% of it holds the source's data set.

## 1. Declare the Redis in replica mode

Put the password of the source's default user, if it has one, in a
`Secret` in the `Redis`'s namespace.

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: old-redis
  namespace: example
stringData:
  password: <the source's password>
---
apiVersion: redis.guid.foo/v1alpha1
kind: Redis
metadata:
  name: cache
  namespace: example
spec:
  engine: redis
  instances: 3
  memory: 2Gi
  storage: {size: 8Gi}
  replica:
    enabled: true
    source:
      host: old-redis     # one label: a Service in this namespace
      port: 6379          # optional, default 6379
      password:           # optional
        secret: old-redis
        key: password
```

The operator qualifies a host of one label to a `Service` in the
`Redis`'s namespace, here `old-redis.example.svc`. A host in another
namespace needs its full name, such as `old-redis.legacy.svc`.

For a
[Sentinel](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/)
set, name the sentinels in place of `host`:

```yaml
    source:
      sentinel:
        masterName: mymaster
        addresses: ["old-sentinel.example.svc:26379"]
      password: {secret: old-redis, key: password}
```

Here `password` is the Redis servers' password. Sentinels with their
own `requirepass` take it in `sentinel.password`:

```yaml
      sentinel:
        masterName: mymaster
        addresses: ["old-sentinel.example.svc:26379"]
        password: {secret: old-sentinel, key: password}
```

The holder is the instance with the new `Redis`'s primary Lease.
It asks the sentinels for the primary on every step and follows each
move. The operator asks them too, to read and pause the source.

While the `Redis` replicates, the holder replicates from the source and
the other instances replicate from the holder. `cache-rw` routes to the
holder, which answers writes with `READONLY`, so clients keep writing
to the source. If the holder fails, the next holder follows the source
in its place.

## 2. Wait for it to catch up, and compare

```sh
kubectl -n example get redis cache -o jsonpath='{.status.replica}{"\n"}'
kubectl -n example get redis cache -o jsonpath='{.status.readyInstances}{"\n"}'
kubectl -n example get redis cache -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
```

Wait for all of these:

- `status.replica.phase` is `Replicating`.
- `status.readyInstances` equals `spec.instances`.
- The condition `SourceReachable` is `True`. When it is `False`, its
  message gives the operator's error.
- `status.replica.lag`, the bytes the holder is behind the source, is
  near 0.

`status.replica.source` is the address the operator last reached, and
`sourceOffset` is the source's offset. The status records the lag only
when it crosses 0, 1 MiB, 64 MiB, or 1 GiB. The metric
`redis_operator_replica_lag_bytes{namespace,redis}` has the live value.

Compare the key counts on the holder, which `status.currentPrimary`
names:

```sh
holder=$(kubectl -n example get redis cache -o jsonpath='{.status.currentPrimary}')
kubectl -n example exec "$holder" -c redis -- sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli INFO keyspace'
```

Run `INFO keyspace` on the source too, with its own client and
password. With `engine: valkey`, the tool is `valkey-cli`. The counts
differ only by the writes that arrive while you compare.

## 3. Stop the clients

Scale the source's clients to zero, or stop their writes. A write that
reaches the source after the promotion is not in the new `Redis`.

## 4. Promote with enabled: false

```sh
kubectl -n example patch redis cache --type=merge -p '{"spec":{"replica":{"enabled":false}}}'
```

The operator then:

1. Runs `CLIENT PAUSE 30000 WRITE` on the source and writes
   `phase: Promoting`. The source accepts no write while the new
   `Redis` catches up.
2. Waits until the holder's offset reaches the source's.
3. Writes `phase: Promoted`, and sets `Adopted` to `False` with the
   reason `TakingWrites`. On its next step the holder stops following
   the source, becomes the primary, and replicates with its own
   password again.
4. Sets `Adopted` to `True` once the holder answers as a writable
   primary.

The pause on the source ends by itself after 30 seconds.

```sh
kubectl -n example get redis cache -o jsonpath='{.status.replica.phase}{"\n"}'
kubectl -n example get redis cache -o jsonpath='{.status.conditions[?(@.type=="Adopted")]}{"\n"}'
```

Success is `phase: Promoted`, and `Adopted` `True` with the reason
`Promoted` and this message:

```text
cache-0 takes writes as the primary
```

Wait for `Adopted` `True`, not only the phase. Until then the holder
can still answer writes with `READONLY`.

## 5. Move the clients

Point the clients at `cache-rw` with the password from the `Secret`
`cache-app`, and start them. The
[`declare-a-redis`](../declare-a-redis/SKILL.md#connect-a-client)
skill shows how a client reads the `Secret`.

## 6. Remove the old server after a soak

Remove the source once the new `Redis` has served long enough for you
to trust it. After `Promoted`, `spec.replica` changes nothing, and you
can remove it. Replica mode never starts again on this `Redis`, even
with `enabled: true`.

## enabled: false is not the same as removing spec.replica

If you remove `spec.replica` while the `Redis` replicates, the
operator promotes at once without pausing the source, because the spec
no longer names it. `Adopted` is then `True` with this message:

```text
spec.replica was removed, so the operator promoted without pausing the source
```

You lose any write the source accepted after the holder's offset. A
write that still lands on the source afterward is not in the new
`Redis`. Remove `spec.replica` only to force a promotion that keeps
failing, and only with the source's clients stopped.

## When the operator cannot reach the source

When the operator cannot connect to the source or to its sentinels, it
checks the holder's replication link to the source.

**The holder's link is up.** The source is up and may still take
writes, so the operator does not promote. It retries with the reason
`SourceUnreachableFromOperator`, as the table below describes. A
`NetworkPolicy` that admits the Redis pods and not the operator causes
this, and so does a host that resolves only in the `Redis`'s
namespace. Admit the operator's pods to the source, and read the
message of `SourceReachable` for the operator's error.

**The holder's link is down too.** The operator treats the source as
down, the disaster-recovery case, and promotes at once without pausing
or waiting. `Adopted` is `True` with the message `neither the operator
nor the holder could reach the source (<error>), so the operator
promoted without waiting`.

A source whose process stops closes the holder's link at once. A
source whose machine is gone leaves the link up until the holder's
`repl-timeout` passes, 60 seconds by default. The promotion can wait
up to that long, through `SourceUnreachableFromOperator` attempts,
before it goes ahead.

Confirm `SourceReachable` is `True` before you set `enabled: false`.

## When the promotion does not happen

Each reason below leaves `phase: Replicating`, sets `Adopted` to
`False` with that reason, and tries again after 30 seconds. Except
with `CatchUpTimedOut`, the message ends with
`To promote without pausing the source, remove spec.replica`.

| Reason | Meaning | What to do |
|---|---|---|
| `CatchUpTimedOut` | The holder had not reached the source's offset 25 seconds into the 30-second pause. The message gives both offsets, or says the holder had no link to the source, or that the source's offset could not be read. The source takes writes again between attempts. | The clients are usually still writing, or the link is slow. Stop the clients, check `redis_operator_replica_lag_bytes`, and let the next attempt run. |
| `PauseRefused` | The source answered but refused `CLIENT PAUSE`, for example because the command is renamed, the user lacks the permission, or the source requires a password and `spec.replica.source` names none (`NOAUTH`). The source is up and still takes writes. | Allow `CLIENT PAUSE` on the source, or stop its clients and remove `spec.replica`. |
| `SourceRefused` | The source answered the connection with an error, such as a wrong password. It is up and may still take writes. | Fix the password in the `Secret`, or the source's settings. |
| `SourceUnreachableFromOperator` | The operator cannot reach the source or its sentinels, and the holder's link to the source is up. | Admit the operator's pods to the source. |
| `PasswordUnreadable` | The operator could not read the source's or the sentinels' password `Secret`, or its key. It says nothing about the source. | Create the `Secret` in the `Redis`'s namespace with the key that `spec.replica.source.password` or `spec.replica.source.sentinel.password` names. |

The operator's log has a line for each attempt:

```sh
kubectl -n redis-operator logs <leader pod> | grep 'redis example/cache'
```

The [`install`](../install/SKILL.md#check-that-it-runs) skill shows how
to find the leader pod.
