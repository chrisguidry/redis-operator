---
name: declare-a-redis
description: "Declare a Redis resource for Redis or Valkey: instances, engine, memory and the maxmemory share, storage or none, scheduling, the metrics exporter beside each instance and the keys it checks; ACL users with passwords in Secrets; TLS from a cert-manager issuer or a Secret; connect clients through the -rw and -ro Services and the -app Secret; read the status and its conditions; scale up and down. Use when an application needs a Redis or Valkey, when an application needs its own restricted user or TLS, when a client cannot connect, or when changing the number of instances."
---

Before the first command, run `kubectl config current-context` and confirm that it names the cluster the person means.

# Declare a Redis

A `Redis` (API group `redis.guid.foo`, version `v1alpha1`) is one
primary and zero or more replicas of [Redis](https://redis.io/) or
[Valkey](https://valkey.io/). Install the operator first with the
[`install`](../install/SKILL.md) skill.

```yaml
apiVersion: redis.guid.foo/v1alpha1
kind: Redis
metadata:
  name: cache
  namespace: example
spec:
  engine: valkey
  instances: 3
  memory: 1Gi
  storage:
    size: 4Gi
```

## The fields

| Field | Default | What it does |
|---|---|---|
| `engine` | `redis` | `redis` or `valkey`. Cannot change after creation. |
| `image` | the operator's `DEFAULT_REDIS_IMAGE` or `DEFAULT_VALKEY_IMAGE` | The server image. `deploy/operator.yaml` sets the defaults, such as `redis:8.10.3` and `valkey/valkey:9.0.7`. A change starts a canary rollout; see the [`upgrade`](../upgrade/SKILL.md) skill. |
| `instances` | `1` | 1 to 9. One is the primary, and the rest are replicas. |
| `memory` | `256Mi` | The container's memory request and limit: a whole number with an optional suffix `Ki`, `Mi`, `Gi`, `Ti`, `k`, `M`, `G`, or `T`. |
| `maxmemoryPolicy` | `noeviction` | The server's `maxmemory-policy`: `noeviction`, `allkeys-lru`, `allkeys-lfu`, `allkeys-random`, `volatile-lru`, `volatile-lfu`, `volatile-random`, or `volatile-ttl`. |
| `storage.size`, `storage.storageClassName` | none | A volume claim for each instance. Cannot change after creation: you cannot add or remove storage later. |
| `storage.whenScaled` | `Retain` | What happens to the volume claim of an instance that a scale-down removes: `Retain` keeps it, and `Delete` deletes it. May change at any time; see "Storage". |
| `minReplicasToWrite` | `1` when `instances` is more than 1, else `0` | The server's `min-replicas-to-write`: the primary refuses writes with `NOREPLICAS` while fewer replicas have acknowledged it within 10 seconds. Must be less than `instances`. A failover keeps every write a client confirmed with `WAIT n`, for `n` at least this value and at least 1. A failover waits until all but this many instances, and at least all but one, report detached with their data. A higher value lets it go ahead with fewer. The value the primary runs with is in `status.minReplicasToWrite`; see "Scale". |
| `cpu` | none | The container's CPU request. There is no CPU limit. |
| `nodeSelector`, `tolerations`, `priorityClassName` | none | Copied into the pod spec. |
| `metrics.enabled` | `true` | Runs [redis_exporter](https://github.com/oliver006/redis_exporter) beside each instance; see "Metrics". |
| `metrics.image` | the operator's `DEFAULT_EXPORTER_IMAGE` | The exporter image, such as `oliver006/redis_exporter:v1.96.0`. |
| `metrics.checkSingleKeys` | none | Keys whose value or length the exporter reports, such as `celery`. A key is in database 0, or write `db1=jobs` for another database. No key may hold a comma. |
| `users` | none | ACL users beside the default user; see "Users". |
| `tls.issuerRef`, `tls.secret`, `tls.plaintext` | none | TLS on port 6380; see "TLS". |
| `tls.minVersion` | `"1.3"` | The lowest TLS version the servers accept. `"1.2"` admits clients without TLS 1.3. |

The [`backups`](../backups/SKILL.md) skill covers `spec.backup` and
`spec.bootstrap`, and the
[`adopt-an-existing-redis`](../adopt-an-existing-redis/SKILL.md) skill
covers `spec.replica`.

### Memory

The server's `maxmemory` is 70% of `memory`. A snapshot, a full resync
to a new replica, and an append-only file rewrite each fork the server.
During a fork, the kernel copies every page that changes. The other 30%
is room for those copies, so the kernel does not kill the container.

With `memory: 1Gi`, the data set may grow to about 717 MiB. At
`maxmemory`, `noeviction` refuses writes with an `OOM` error, and the
other policies evict keys.

### Storage

With `storage`, each instance has a volume claim from the
`StatefulSet`'s claim template `data`. The append-only file is on, with
`appendfsync everysec`, and a restarted pod comes back with its data.

`storage.whenScaled` sets the `StatefulSet`'s
[`persistentVolumeClaimRetentionPolicy.whenScaled`](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#persistentvolumeclaim-retention).
With `Retain`, the default, a scale-down leaves the claim of each
instance it removes. A scale-up brings the instance back on its old
claim, with the data it had then. A scale to zero by any client, such
as a maintenance script that stops the operator first, leaves every
claim and its data.

Before the `StatefulSet` shrinks, the operator lists each instance it
removes in `status.retiredInstances`: `Retiring` while its pod runs,
and `Gone` once the `StatefulSet` no longer holds its ordinal. A
failover counts a `Retiring` instance the same as an instance that
stays. A `Gone` instance
that a scale-up brought back may lack writes from after the
scale-down, so a failover neither counts it toward its quorum nor
promotes it until it follows the primary again.

Once it follows the primary, the operator drops it from the list. If
you raise `instances` back before the `StatefulSet` shrinks, the
operator drops the `Retiring` entries. A scale to zero that the
operator did not make lists nothing, so every instance comes back the
same way it does after an ordinary restart.

`Delete` deletes the claim of each removed instance, which reclaims the
storage after a scale-down meant to last. With `Delete`, a scale to
zero by anything deletes every claim, and the data too when the storage
class's reclaim policy is `Delete`. Deleting the `Redis` leaves every
claim under either value.

Without `storage`, the data lives in an `emptyDir` and in the replicas,
with snapshots and the append-only file off. A restarted instance
comes back empty and copies the data from the primary, even when a
backup or a sync left a snapshot in the `emptyDir`.

If every instance restarts at once, the data is gone. The operator
starts an empty data set on instance 0 and sets the condition
`DataLost` with the reason `AllInstancesEmpty`. A `Redis` of one
instance without storage does this each time its pod restarts,
including on an image or operator upgrade. A `Redis` that still
replicates from an adoption source sets no `DataLost`, because instance
0 copies the source again.

### Metrics

Each pod runs redis_exporter in a container named `metrics`, which
reads its own server over 127.0.0.1 with the password from `cache-app`.
It serves on port 9121, the container port named `metrics`, under
redis_exporter's own series names, such as `redis_up`, `redis_memory_used_bytes`, `redis_memory_max_bytes`, `redis_connected_clients`, `redis_connected_slaves`, and `redis_master_repl_offset`, so dashboards
and alert rules written for redis_exporter work. It reads Valkey too.
Every instance reports itself, so a replica's link and lag are visible, not only the primary's.

To alert on a queue's length, name the key:

```yaml
spec:
  metrics:
    checkSingleKeys: [celery]
```

The exporter then serves `redis_key_size{db="db0",key="celery"}` on
every instance. A replica's value can trail the primary's, so select
the primary in a rule, such as
`redis_key_size{key="celery", redis_role="primary"}`. The
`redis_role` label comes from the
[monitoring component](../install/SKILL.md#the-monitoring-component).

A change to `spec.metrics`, including `metrics.enabled: false`, and
the release that first adds the exporter each roll every pod once: the
replicas one at a time, a switchover, then the old primary. The
exporter counts toward the pod's readiness. An exporter image that
cannot be pulled stops the roll at its first replica. An exporter that
crashes removes its pod from its `Service` until it restarts.

### Placement

Every pod has a required anti-affinity on `kubernetes.io/hostname`, so
no two instances of one `Redis` share a node. A `Redis` of three
instances needs three nodes that its `nodeSelector` and `tolerations`
admit. A pod that cannot be placed stays `Pending`, and the `Redis`
reports `InstancesNotReady`.

## What the operator makes

The `Redis` owns every object below, so deleting the `Redis` deletes
them.

| Object | Name | Purpose |
|---|---|---|
| `StatefulSet` | `cache` | the pods `cache-0`, `cache-1`, ..., and their claims |
| `Service` | `cache-rw` | the primary, port 6379 |
| `Service` | `cache-ro` | the replicas, port 6379 |
| `Service` | `cache-nodes` | headless, one name for each pod |
| `Secret` | `cache-app` | connection details |
| `Certificate` | `cache-tls` | with `tls.issuerRef` only: the certificate that [cert-manager](https://cert-manager.io/) issues into the `Secret` `cache-tls` |
| `ServiceAccount`, `Role`, `RoleBinding` | `cache` | what the instance managers may read and write |
| `PodDisruptionBudget` | `cache-primary` | `minAvailable: 1` on the primary, when the `StatefulSet` has more than one pod |
| `PodDisruptionBudget` | `cache-replicas` | one replica may be evicted at a time, and one pod while no pod carries the primary label |
| `Lease` | `cache-primary` | held by the primary's instance manager |

Each pod carries the label `redis.guid.foo/cluster: cache`. The
operator writes `redis.guid.foo/role: primary` on the pod that holds
the `Lease`, and `redis.guid.foo/role: replica` on the others. The
`Service` objects and the budgets select on that label.

## Connect a client

The `Secret` `cache-app` holds:

| Key | Value |
|---|---|
| `password` | the default user's password, 48 hex characters |
| `host` | `cache-rw.example.svc` |
| `port` | `6379` |
| `uri` | `redis://:<password>@cache-rw.example.svc:6379` |
| `ro-uri` | `redis://:<password>@cache-ro.example.svc:6379` |
| `tls-port`, `tls-uri`, `tls-ro-uri` | with `tls` only: `6380`, and the URIs with `rediss://` and port 6380 |

With `tls` and `plaintext: false`, `port`, `uri`, and `ro-uri` contain the
TLS values too, because port 6379 is closed.

The operator creates the `Secret` once, keeps its password, and
rewrites the other keys when `tls` changes them. Do not delete it. A
server reads its password from it when its container starts, and the
container cannot start without it. A recreated `Secret` has a new
password that the running servers do not have.

The password is hex, so it needs no escaping in a URL. A client in the
same namespace can take the whole URI:

```yaml
env:
  - name: REDIS_URL
    valueFrom:
      secretKeyRef: {name: cache-app, key: uri}
```

Or it can build a URL with a database number, with Kubernetes's
[`$(VAR)` expansion](https://kubernetes.io/docs/tasks/inject-data-application/define-interdependent-environment-variables/).
The variable must come earlier in the list:

```yaml
env:
  - name: REDIS_PASSWORD
    valueFrom:
      secretKeyRef: {name: cache-app, key: password}
  - name: REDIS_URL
    value: redis://:$(REDIS_PASSWORD)@cache-rw:6379/0
```

A client in another namespace uses `cache-rw.example.svc` and needs
its own copy of the password, because a pod cannot read a `Secret` in
another namespace. In a namespace that denies ingress by default, the
Redis pods need a `NetworkPolicy` that admits the client on 6379.

Any Redis client works, and none needs
[Sentinel](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/)
support. Send writes to `cache-rw` and reads that may lag to
`cache-ro`. `cache-ro` has no endpoints when `instances` is 1.

A pod has the label `redis.guid.foo/role: primary` only while it
holds the primary `Lease` and is `status.targetPrimary`. When a
switchover or failover starts, the operator takes the label off the old
primary at once, so `cache-rw` refuses new connections until the new
primary takes the `Lease`. In a planned switchover, the old primary
pauses its clients' writes while it is still primary. It waits until
its pod has lost the label, plus 5 seconds, then closes its normal and
pub/sub client connections. It hands the role over, and closes them
again as it ends the pause. It holds the writes for at most 30
seconds. A held write gets a closed connection, not `READONLY`.
The [`troubleshoot`](../troubleshoot/SKILL.md#a-client-gets-a-closed-or-refused-connection-or-readonly)
skill gives each step.

A client must reconnect after a closed connection, and retry a refused
connection until the new primary takes over. When a switchover has not
finished in 30 seconds, the operator gives it up, and the old primary
takes the label back. Most clients reconnect on their own. Check that
your client's retries cover 30 seconds.

## Users

`users` declares ACL users beside the default user. Each user takes its
password from a key of a `Secret` in the same namespace:

```sh
kubectl -n example create secret generic app-user --from-literal=password="$(openssl rand -hex 24)"
```

```yaml
spec:
  users:
    - name: app
      password: {secret: app-user, key: password}
      rules: "~app:* &app:* +@all -@dangerous"
```

`rules` are ACL rules as
[`ACL SETUSER`](https://redis.io/docs/latest/commands/acl-setuser/)
takes them, separated by spaces: `~pattern` for keys, `&pattern` for
pub/sub channels, `+@category` and `-command` for commands, and
selectors in parentheses. The CRD refuses rules that set a password
(`>`, `<`, `#`, `!`, `nopass`, `resetpass`), and it refuses `on`,
`off`, and `reset`, because the operator sets those. A name is letters,
digits, `.`, `_`, and `-`, and cannot be `default`.

Every instance manager sets the users on its own server, replicas
included, so a failover keeps them. It reads the users and their
Secrets every 10 seconds, so a change to `users` or to a password's
`Secret` applies within about 10 seconds, with no restart and no roll.
Connections that already authenticated keep their session, and new
ones need the new password. A removed user can still log in until every
server deletes it, within the same 10 seconds. The instance manager
leaves alone a user that you made by hand with `ACL SETUSER`.

The instance manager skips a user whose `Secret` or key is missing,
whose password is empty, or whose rules the server refuses. It logs
why, and the [`troubleshoot`](../troubleshoot/SKILL.md#logs) skill shows how
to read that log. The default user and its password in
`cache-app` keep every permission, and the operator, the exporter, and
replication use them.

A client connects with the user's name and password:

```yaml
env:
  - name: REDIS_PASSWORD
    valueFrom:
      secretKeyRef: {name: app-user, key: password}
  - name: REDIS_URL
    value: redis://app:$(REDIS_PASSWORD)@cache-rw:6379/0
```

The operator makes no connection `Secret` for each user.

## TLS

`tls` serves TLS on port 6380, named `redis-tls`, on every pod and
`Service`. The certificate comes from a cert-manager issuer or from a
`Secret`.

With an issuer, the operator makes the `Certificate` `cache-tls`, and
cert-manager, which you install first, writes its `Secret` `cache-tls`.
The issuer must sign names inside the cluster, as a CA issuer does,
and an ACME issuer cannot.

```yaml
spec:
  tls:
    issuerRef: {name: internal-ca, kind: ClusterIssuer}   # kind defaults to Issuer
```

The `Certificate`'s key is ECDSA P-384, and cert-manager makes a new
key at each renewal (`rotationPolicy: Always`). The `Certificate`
covers `cache-rw` and `cache-ro` in four forms each: the short name,
the name with the namespace, the name with `.svc`, and the name with
`.svc.cluster.local`. It also covers every pod
under `*.cache-nodes.example.svc`, and `127.0.0.1`.

A `Secret` you keep must hold `tls.crt`, `tls.key`, and `ca.crt`. Its
certificate must name the hosts your clients dial:

```yaml
spec:
  tls:
    secret: cache-tls
```

`plaintext` defaults to `false`: each instance closes port 6379 once
every instance of the `Redis` serves TLS. With `plaintext: true`, 6379
stays open beside 6380. Clients authenticate with passwords, and the
servers ask for no client certificate.

The servers accept TLS 1.3 only. A client with no TLS 1.3 fails its
handshake: [Java](https://openjdk.org/) 8 before 8u261,
[OpenSSL](https://openssl-library.org/) before 1.1.1, and
[Python](https://www.python.org/) linked to either. Set
`minVersion: "1.2"` to let such a client connect until you update it:

```yaml
spec:
  tls:
    issuerRef: {name: internal-ca, kind: ClusterIssuer}
    minVersion: "1.2"
```

A change to `minVersion` applies within about 10 seconds, with no
restart, and open connections stay up. A new certificate in the
`Secret`, such as cert-manager's renewal, also loads into every server
within about 10 seconds with no restart. Open connections keep the
certificate they started with. Replicas follow the primary over TLS,
and verify its certificate against `ca.crt`.

A client needs the CA that signed the certificate. With a CA issuer,
that is the `ca.crt` of the issuer's own `Secret`. Copy it into a
`ConfigMap` or `Secret` that the client mounts, or distribute it with
[trust-manager](https://cert-manager.io/docs/trust/trust-manager/). Do
not mount `cache-tls` in a client, because it holds the servers'
private key.

```yaml
env:
  - name: REDIS_URL
    valueFrom:
      secretKeyRef: {name: cache-app, key: tls-uri}
```

### Turn TLS on for an existing Redis

Adding `tls` changes the pod template, so the operator rolls every pod
once. Replication keeps working during the roll. An instance closes
6379 only once every pod serves TLS, and it replicates over plaintext
from a pod that does not.

If `plaintext` is `false`, `cache-app`'s `uri` moves to `rediss://` at
once. Clients that do not trust the CA fail once 6379 closes. To move
clients over without an outage:

1. Set `tls` with `plaintext: true`, and wait until `kubectl get redis`
   shows every instance ready.
2. Point the clients at `tls-uri`, with the CA.
3. Set `plaintext: false`. Each instance closes 6379 within about a
   second, and no pod restarts.

Removing `tls` rolls the pods back to plaintext. Each instance reopens
6379 as soon as it sees a pod without TLS. Closing 6379 at run time
needs Redis 7 or Valkey 7.2 or later, and every pinned image is.

## Read the status

```sh
kubectl -n example get redis cache
kubectl -n example get redis cache -o wide
kubectl -n example get redis cache -o yaml
```

The columns are `ENGINE`, `INSTANCES`, `READY` (`status.readyInstances`),
`PRIMARY` (`status.currentPrimary`), `STATUS` (the `Ready` condition),
and `AGE`. `-o wide` adds `IMAGE` (`status.image`), `TARGET`
(`status.targetPrimary`), and `REASON` (the `Ready` condition's
reason).

In the status:

- `targetPrimary` is the operator's decision: the instance that should
  be primary, or `pending` while a failover chooses one.
- `currentPrimary` is the instance that holds the `Lease`.
- `instances` lists each pod with its `role` (`primary`, `replica`,
  `detached`, or `starting`) and `ready`. The replication offsets are
  redis_exporter's series, such as `redis_master_repl_offset`.
- `switchover` is set while a planned switchover runs, with `from`,
  `to`, `reason`, and `startedAt`.

The `troubleshoot` skill lists each reason of the `Ready` condition in
[The conditions](../troubleshoot/SKILL.md#the-conditions). A primary is ready when it holds the `Lease`. A replica is ready when
its replication link to the primary is up.

Wait for a new `Redis`:

```sh
kubectl -n example wait redis/cache --for=condition=Ready --timeout=5m
```

## Scale

Change `instances`:

```sh
kubectl -n example patch redis cache --type=merge -p '{"spec":{"instances":3}}'
```

Scaling up adds pods with the next ordinals. Each new replica copies
the data set from the primary with a full resync, which forks the
primary.

The primary runs with `status.minReplicasToWrite`, not with the spec's
value. A new `Redis` starts with the two values equal. When the spec's
value rises, as the default does from 0 to 1 when `instances` goes past 1, the operator raises the
status value only as far as the replicas the primary reports as
synced. A scale from one instance then keeps taking writes while the
first replica syncs. Once raised, the value stays when replicas go
away, so a primary with no replica refuses writes it could lose. When
the spec's value falls, the status value falls at once.

```sh
kubectl -n example get redis cache -o jsonpath='{.status.minReplicasToWrite}{"\n"}'
```

Scaling down removes the pods with the highest ordinals. When the
primary is one of them, the operator keeps the `StatefulSet` at its old
size and switches over, with the reason `ScaleDown`, to the most
caught-up replica that stays. It shrinks the `StatefulSet` once that
replica holds the `Lease`.

Each replica that the scale-down removes first detaches, so it
acknowledges no more writes. It waits to detach until the primary's
entry in `status.instances` shows a `min-replicas-to-write` that the
remaining instances can meet. The primary then never refuses writes
because a replica left. The `StatefulSet` shrinks once every
remaining replica has reached the removed ones' offsets, so a write
confirmed with `WAIT` on a removed replica is on one that stays.

A later scale-up brings removed instances back as replicas that copy
the data from the primary, whatever `storage.whenScaled` is. Scaling
to one instance removes the `cache-primary`
`PodDisruptionBudget`, so a drain can evict the only pod.

The operator does not report claims left by a scale-down. Each claim
is named `data-<redis>-<ordinal>`, so the claims at or above
`instances` belong to no pod. After scaling `cache` to one instance:

```sh
kubectl -n example get pvc -l redis.guid.foo/cluster=cache
kubectl -n example delete pvc data-cache-1 data-cache-2
```

Delete them only once the scale-down is meant to last. To have the
`StatefulSet` delete them, set `storage.whenScaled: Delete` before the
scale-down, because the `StatefulSet` deletes a claim only when it
removes the pod. Setting it afterwards deletes no claim already left.

A pod that a scale-down removes may have a write confirmed with `WAIT`,
and a failover can still name that pod as the next primary. The
`StatefulSet` does not shrink while:

- a failover is pending,
- no instance holds the `Lease`,
- the holder's pod is not ready, or its manager does not answer as
  primary,
- a switchover is moving the primary.

Once the next primary holds the `Lease`, the scale-down goes on as
above. If the new primary is one of the pods it removes, a `ScaleDown`
switchover comes first. While it waits, the budgets still let a drain
evict only one replica at a time. A scale-up waits the same way,
because the new pods start empty and could not help a failover. The
`Ready` message of each wait is in
[The conditions](../troubleshoot/SKILL.md#the-conditions).

If you set `minReplicasToWrite`, the API server refuses a scale to a
count at or below it, so lower it in the same edit.

## Delete

```sh
kubectl -n example delete redis cache
```

This deletes the pods, the `Service` objects, the `Secret`, the
budgets, and the `Lease`. The volume claims from `storage`, named
`data-cache-0`, `data-cache-1`, and so on, stay with their data until
you delete them:

```sh
kubectl -n example delete pvc -l redis.guid.foo/cluster=cache
```

`Backup` objects that name the `Redis` stay, with their snapshots.
