# redis-operator

redis-operator runs [Redis](https://redis.io/) and
[Valkey](https://valkey.io/) on [Kubernetes](https://kubernetes.io/),
and keeps one writable primary through pod deletions, node drains,
crashes, and image upgrades.

You declare a `Redis`:

```yaml
apiVersion: redis.guid.foo/v1alpha1
kind: Redis
metadata:
  name: cache
  namespace: example
spec:
  engine: valkey   # or redis, the default
  instances: 3     # one primary and two replicas
  memory: 512Mi    # the container's memory limit; maxmemory is 70% of it
  storage:
    size: 2Gi      # without storage, the data lives only in memory
```

The operator starts a primary and two replicas, each on its own node.
It makes a `Service` for the primary, a `Service` for the replicas, and
a `Secret` with the password and the connection URL. `engine: redis`
runs Redis 8 and `engine: valkey` runs Valkey 9, from the images each
project publishes.

redis-operator is for anyone who runs Redis or Valkey on Kubernetes and
wants failover without
[Sentinel](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/).
The operator decides failover itself, the way
[CloudNativePG](https://cloudnative-pg.io) does for
[PostgreSQL](https://www.postgresql.org/). Any Redis client works.

A planned switchover, such as one before a node drain, loses no write.
With the default settings, a failover keeps every write that a client
confirmed on a replica with Redis's `WAIT 1` command.

The same operator backs a `Redis` up to an
[S3](https://aws.amazon.com/s3/)-compatible store or a volume, adopts a
Redis or Valkey that runs elsewhere, and rolls a new server image
through a canary. It also sets ACL users and TLS on every instance, and
runs a metrics exporter in each pod.

## Install

You need:

- A Kubernetes cluster with one schedulable node for each instance of
  a `Redis`.
- `kubectl`, with cluster-admin rights.

The operator is a [kustomize](https://kustomize.io/) base in
[`deploy/`](deploy/). The base creates no namespace, so create one:

```sh
kubectl create namespace redis-operator
```

Releases are calendar versions, listed on the
[releases page](https://github.com/chrisguidry/redis-operator/releases).
Write a `kustomization.yaml` that pins the base and the image to the
same release:

```yaml
# kustomization.yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: redis-operator
resources:
  - https://github.com/chrisguidry/redis-operator//deploy?ref=2026.12.03-001
images:
  - name: ghcr.io/chrisguidry/redis-operator
    newTag: 2026.12.03-001
```

Apply it from the directory that holds it:

```sh
kubectl apply -k .
kubectl -n redis-operator rollout status deployment/redis-operator
```

The [`install`](skills/install/SKILL.md) skill covers
[Flux](https://fluxcd.io/), the monitoring component, each
`NetworkPolicy`, and upgrades.

## First use

Save the `Redis` above as `cache.yaml`, then apply it:

```sh
kubectl create namespace example
kubectl apply -f cache.yaml
kubectl get redis -n example
```

```text
NAME    ENGINE   INSTANCES   READY   PRIMARY   STATUS   AGE
cache   valkey   3           3       cache-0   True     1m
```

Clients write through the `Service` `cache-rw` and read from
`cache-ro`, both on port 6379. The `Secret` `cache-app` holds
`password`, `host`, `port`, `uri`, and `ro-uri`. A client in the same
namespace can build its URL from the password:

```yaml
env:
  - name: REDIS_PASSWORD
    valueFrom:
      secretKeyRef: {name: cache-app, key: password}
  - name: REDIS_URL
    value: redis://:$(REDIS_PASSWORD)@cache-rw:6379/0
```

During a switchover or a failover, `cache-rw` refuses new connections
until the new primary takes over. A client that retries its connection
reaches the new primary. Check that your client retries for at least
30 seconds.

## Skills

[`skills/`](skills/) holds a guide for each task, as
[Agent Skills](https://agentskills.io/):

- [`install`](skills/install/SKILL.md): install the operator, add
  monitoring and NetworkPolicies, upgrade it, and remove it.
- [`declare-a-redis`](skills/declare-a-redis/SKILL.md): declare a
  `Redis` with storage, users, and TLS, connect clients, and scale it.
- [`backups`](skills/backups/SKILL.md): back up to S3 or a volume, on
  demand or on a schedule, and restore into a new `Redis`.
- [`adopt-an-existing-redis`](skills/adopt-an-existing-redis/SKILL.md):
  move a Redis or Valkey that runs elsewhere into a `Redis`.
- [`upgrade`](skills/upgrade/SKILL.md): move a `Redis` to another
  server image through a canary, and upgrade the operator.
- [`troubleshoot`](skills/troubleshoot/SKILL.md): read a `Redis` that
  is not ready, from its conditions and Events to the logs, and act on
  an alert.

The repository is its own plugin marketplace. In
[Claude Code](https://claude.com/product/claude-code):

```sh
claude plugin marketplace add chrisguidry/redis-operator
claude plugin install redis-operator@redis-operator
```

The skills then run as `/redis-operator:install`,
`/redis-operator:backups`, and so on. In
[Codex](https://github.com/openai/codex):

```sh
codex plugin marketplace add chrisguidry/redis-operator
codex plugin add redis-operator@redis-operator
```

Any other agent that reads Agent Skills can take `skills/` directly,
for example with
`npx skills add https://github.com/chrisguidry/redis-operator`.

## More

The design is in [`plans/00-design.md`](plans/00-design.md).

MIT. See [LICENSE](LICENSE).

Report a problem at <https://github.com/chrisguidry/redis-operator/issues>.
