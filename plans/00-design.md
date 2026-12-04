# redis-operator design

redis-operator runs [Redis](https://redis.io/) and
[Valkey](https://valkey.io/) on [Kubernetes](https://kubernetes.io/)
from one `Redis` resource that declares how big and how available the
data should be. The design follows
[CloudNativePG](https://cloudnative-pg.io) (CNPG). The operator decides
which instance is the primary and records the decision in the
Kubernetes API. An instance manager inside each pod acts on that
decision. When the instance manager cannot confirm the decision, it
fences its own server.

## Why

A team that runs Redis or Valkey on Kubernetes needs one writable
primary through pod deletions, node drains, crashes, and image
upgrades, and no loss of a confirmed write in a failover. The usual
answer is
[Redis Sentinel](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/),
which fails in three ways that this project avoids:

- A sentinel resolves host names inside its single event loop. A
  stalled lookup can stop it in the middle of a failover.
- Sentinels agree through gossip and epochs. A sentinel that has not
  seen the new epoch can demote the new primary, and the set then has
  no primary.
- Nothing fences an old primary. [Jepsen measured Sentinel losing
  acknowledged writes under partition](https://aphyr.com/posts/283-call-me-maybe-redis).

Backups, restores, adoption, and image upgrades are part of the same
project, because each one changes which instance has the data, so
each one has to follow the same rules.

## Principles

- **The operator decides failover, and Sentinel does not run.** The
  decision is a record in the Kubernetes API. The operator's write of
  that record fails when the operator read stale state, so two
  decisions made from the same read cannot both succeed.
- **An instance serves as primary only while it holds the primary's
  lease.** An instance that cannot confirm that it should be primary
  stops taking writes and keeps its data. A primary whose peers agree
  with it keeps serving, so a healthy primary keeps serving through an
  API server outage.
- **Two primaries take writes at the same time for at most about one
  lease period.**
- **The server fences itself too.** With replicas, a primary that
  loses its replicas refuses writes, even when its instance manager is
  stalled.
- **A planned change loses no write.** A drain, a spec change, or a
  deleted primary pod moves the primary with the server's own
  `FAILOVER` command. That command swaps the roles only after the
  replica has every write.
- **An unplanned failover keeps every write that a client confirmed on
  enough replicas.** The operator promotes a replica only after enough
  instances answer that at least one of them has each such write. A
  person can force a promotion without that. Redis replicates
  asynchronously, so a write that no replica acknowledged can be lost
  in any design.
- **Users keep the images their engine publishes.** The operator's
  binary runs in front of the stock server and uses only commands that
  both Redis and Valkey have.
- **The operator keeps no state that the API server does not hold,**
  except the times of events, such as when each instance manager last
  answered. Any replica of the operator can take over from the last
  one.

The design accepts three costs:

- Detection is slower than Sentinel's, because an unplanned failover
  waits for the failed primary's lease to expire.
- No failover happens while the API server is down. CNPG makes the
  same choice.
- This project's own code decides failover. Its lease protocol follows
  CNPG's protocol, and that protocol is safe only while the clock skew
  between machines is bounded.

## Architecture

- **The operator** runs as replicas that elect a leader. The leader
  watches the resources and the pods, nodes, and leases they depend on,
  and it polls each instance manager. It decides the primary, failovers,
  switchovers ahead of a drain, the order of a rolling change, backup
  starts, the promotion of an adopted server, and whether a canary of
  a new image passes. It writes each decision to the resource's
  status, and makes the objects each `Redis` needs, such as its
  `StatefulSet`, `Service` objects, and connection `Secret`.
- **The instance manager** is the same binary, run as the entrypoint
  of each Redis pod. It starts and supervises the server, and carries
  out the role that the status and the lease give it. It fences the
  server when it cannot confirm that role, and it sets the server's
  users and TLS certificate. It takes and restores snapshots, and replicates from the
  source of an adoption.
- **The Kubernetes API server** is the record. The resource's status
  names the instance that should be primary, and a lease names the
  instance that is.
- **The server** is the engine's stock Redis or Valkey.
- **Clients** connect through a `Service` that selects the primary or
  the replicas. Any Redis client works, and none needs Sentinel
  support.
- **The backup store** is an [S3](https://aws.amazon.com/s3/)-compatible
  object store or a shared volume, for snapshots that outlive the pods.

The operator sees every instance, so it makes the decisions that need
all of them. The instance manager runs beside the server, so it can
fence the server when the operator or the API server is out of reach.
The API server keeps the decisions, so a restart of the operator or of
an instance manager loses no state.
