# redis-operator design

redis-operator runs [Redis](https://redis.io/) and
[Valkey](https://valkey.io/) on [Kubernetes](https://kubernetes.io/)
from one resource that declares how big and how available the data
should be. It is modeled on [CloudNativePG](https://cloudnative-pg.io)
(CNPG): the operator decides which instance is the primary, records the
decision through the Kubernetes API, and an instance manager inside
each pod carries the decision out and fences its own server when it
cannot confirm it.

## Why

A team that runs Redis or Valkey on Kubernetes needs one writable
primary that survives pod deletions, node drains, crashes, and image
upgrades, and it needs every write that a client confirmed to survive
a failover. The usual answer is
[Redis Sentinel](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/),
and Sentinel fails in the ways this project exists to avoid:

- A sentinel resolves host names inside its single event loop, so a
  stalled lookup can stop it in the middle of a failover.
- Sentinels agree through gossip and epochs. A sentinel that has not
  seen the new epoch can demote the new primary, and the set then has
  no primary.
- Nothing fences an old primary. [Jepsen measured Sentinel losing
  acknowledged writes under partition](https://aphyr.com/posts/283-call-me-maybe-redis).

The same project also backs a `Redis` up, restores it, adopts a server
that runs elsewhere, and upgrades its server image, because each of
those changes which instance holds the data and has to follow the same
rules.

## Principles

- **The operator decides failover, and Sentinel does not run.** The
  decision is a record in the Kubernetes API, and a write of it fails
  when the operator read stale state, so two decisions cannot both
  land.
- **An instance serves as primary only while it holds the primary's
  lease.** An instance that cannot confirm that it should be primary
  stops taking writes and keeps its data. A primary whose peers agree
  with it keeps serving, so an API server outage alone stops no
  healthy primary.
- **Two primaries never take writes at once for longer than about one
  lease period.**
- **The server fences itself too.** With replicas, a primary that
  loses its replicas refuses writes even when its instance manager is
  stalled.
- **A planned change loses no write.** A drain, a spec change, or a
  deleted primary pod moves the primary with the server's own failover
  command, which swaps the roles only after the replica has every
  write.
- **An unplanned failover keeps every write that a client confirmed on
  enough replicas.** It promotes only once enough instances answered
  that one of them holds each such write, unless a person forces it.
  A write that no replica
  acknowledged can be lost, because Redis replicates asynchronously,
  and no design changes that.
- **Users keep the images their engine publishes.** The operator's own
  binary runs in front of the stock server, and it uses only commands
  that both Redis and Valkey have.
- **The operator keeps no state that the API server does not hold,**
  except what time measures. Any replica of the operator can take over
  from the last one.

The design accepts three costs. Detection is slower than Sentinel's,
because an unplanned failover waits for the failed primary's lease to
expire. No failover happens while the API server is down, the same
choice CNPG makes. And this project's own code decides: its lease
protocol follows CNPG's, whose safety holds only for bounded clock
skew between machines.

## Architecture

- **The operator** runs as replicas that elect a leader. The leader
  watches the resources and the pods, nodes, and leases they depend on,
  polls each instance manager, and decides: which instance is the
  primary, when to fail over, when to switch over ahead of a drain, the
  order of a rolling change, when a backup starts, when an adopted
  server is promoted, and whether a canary of a new image passes. It
  writes each decision to the resource's status, and it makes the
  objects each `Redis` needs, such as its `StatefulSet`, its Services,
  and its connection Secret.
- **The instance manager** is the same binary, run inside each Redis
  pod as the entrypoint in front of the server. It starts and
  supervises the server, carries out the role that the status and the
  lease give it, fences the server when it cannot confirm that role,
  and sets the server's users and TLS certificate. It takes snapshots
  and restores them, and replicates from the source of an adoption.
- **The Kubernetes API server** is the record. The resource's status
  names the instance that should be primary, and a lease names the
  instance that is.
- **The server** is Redis or Valkey, unchanged, from the engine's own
  image.
- **Clients** connect through Services that select the primary or the
  replicas, so any Redis client works and none needs Sentinel support.
- **The backup store** is an [S3](https://aws.amazon.com/s3/)-compatible
  object store or a shared volume, which holds the snapshots that
  outlive the pods.

The work is divided this way because each part can act where the
others cannot. The operator sees every instance, so it makes each
decision that needs all of them. The instance manager runs beside the
server, so it can fence the server when the operator or the API server
cannot be reached. The API server holds the decision between them, so
neither keeps state that a restart would lose.
