---
name: upgrade
description: "Move a Redis to another server image through the operator's canary rollout, read status.rollout and the RolloutFailed condition, tune CANARY_SOAK and CANARY_TIMEOUT, roll back a failed image, and upgrade the operator itself, which rolls every Redis's pods. Use when changing spec.image, when a rollout stays in Canary or ends Failed, or when moving the operator to a new release."
---

Before the first command, run `kubectl config current-context` and confirm that it names the cluster the person means.

# Upgrade

A new server image in `spec.image` and a new operator release both
roll a `Redis`'s pods, one pod at a time: the replicas first,
highest ordinal first, then a switchover to an updated replica, then
the old primary. A planned switchover loses no write.

Take a `Backup` before a server upgrade, with the
[`backups`](../backups/SKILL.md#take-a-backup) skill. You undo a failed
upgrade or downgrade by restoring that `Backup` into a new `Redis` on
the old version.

## Change the server image

```sh
kubectl -n example patch redis cache --type=merge -p '{"spec":{"image":"redis:8.10.4"}}'
```

`status.image` is the image every instance runs. When `spec.image`
differs from it, the operator starts a rollout and records it in
`status.rollout`:

| Field | Meaning |
|---|---|
| `image` | the image the rollout moves to |
| `phase` | `Canary`, `Rolling`, or `Failed` |
| `canary` | the replica that proves the image |
| `startedAt` | when the rollout started |
| `reason` | why the canary failed |

1. **Canary.** The operator applies the new image to the
   `StatefulSet` and deletes only the pod of the canary, the replica
   with the highest ordinal.
2. **Proof.** The canary passes when its pod runs the new pod template,
   is ready, has its replication link up, and is within 1 MiB of the
   primary's offset. It must stay so for the canary soak, 30 seconds by
   default. A check that fails restarts the soak.
3. **Rolling.** The other pods roll in the order above, each after
   every pod is ready again.
4. **Done.** When every pod runs the new template and is ready, the
   operator writes the new image to `status.image`, clears
   `status.rollout`, and sets `RolloutFailed` to `False` with the
   reason `Completed`.

A `Redis` of one instance has no replica for a canary. Its rollout
starts in `Rolling` and deletes the only pod, so the `Redis` serves
nothing until the new pod is ready. Without `storage`, the restart
loses the data.

Watch the rollout:

```sh
kubectl -n example get redis cache -o wide -w
kubectl -n example get redis cache -o jsonpath='{.status.rollout}{"\n"}'
kubectl -n example get pods -l redis.guid.foo/cluster=cache -L controller-revision-hash,redis.guid.foo/role
```

Nothing rolls while a failover or a switchover runs, while no instance
holds the primary `Lease`, or while the `StatefulSet` has fewer pods
than `instances`.

### A canary that fails

If the canary is not proven within the canary timeout, 5 minutes from
the start of the rollout by default, the rollout fails. The operator:

- writes `phase: Failed` and a `reason`, the first of these that
  exists: the container's waiting reason, such as `ImagePullBackOff` or
  `CrashLoopBackOff`; the error the instance manager reported; or that
  the canary could not replicate from the primary. A server that
  cannot read the primary's
  [RDB](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
  format shows the last one.
- puts `status.image` back on the `StatefulSet` and deletes the canary
  again, so it returns on the image that works.
- sets `RolloutFailed` to `True` with the reason `CanaryFailed`, and a
  message that names the canary, the image, and the reason.

A failed rollout never touches the primary, and the operator does not
try the same image again. To end the failed rollout, set `spec.image`
back to `status.image`. The operator then clears `status.rollout` and
sets `RolloutFailed` to `False` with the reason `Reverted`. To try
another image, set `spec.image` to it. A change of `spec.image` during
a rollout starts a new rollout with a new canary.

### Downgrades

A downgrade runs the same stages. It completes when the old version
can read the data, as a patch release with the same RDB format can.
Otherwise it fails at the canary, because a replica on an older version
refuses a newer primary's snapshot. The data stays whole on the newer
version. To go back, restore the `Backup` you took before the upgrade.

### Canary timings

The operator reads two environment variables, each a
[Go duration](https://pkg.go.dev/time#ParseDuration) such as `90s`:

| Variable | Default | What it sets |
|---|---|---|
| `CANARY_SOAK` | `30s` | how long the canary must stay proven |
| `CANARY_TIMEOUT` | `5m` | how long from the start of a rollout before the canary fails |

Set them on the operator's `Deployment` through the kustomization you
install from, so the next apply does not remove them:

```yaml
patches:
  - target: {kind: Deployment, name: redis-operator}
    patch: |
      - op: add
        path: /spec/template/spec/containers/0/env/-
        value: {name: CANARY_SOAK, value: 2m}
```

A large data set takes longer to sync to the canary, so raise
`CANARY_TIMEOUT` above the time a full resync takes.

### Other spec changes

A change of `memory`, `cpu`, `nodeSelector`, `tolerations`,
`priorityClassName`, or a backup volume changes the pod template. The
operator rolls the pods in the same order, without a canary.

## Upgrade the operator

Move the kustomization's `ref` and `newTag` to the new release
together, and apply it, as the
[`install`](../install/SKILL.md#pin-a-release) skill shows.

1. The `Deployment` `redis-operator` rolls its two replicas. No Redis
   pod restarts, and the instance managers keep serving.
2. The new operator writes its own image into the init container
   `install-manager` of each `StatefulSet`, which installs the instance
   manager in each pod. That changes the pod template, so the operator
   rolls each `Redis`'s pods in the order above, without a canary. The
   switchover has the reason `Rollout`.

Check which instance manager each `Redis` runs:

```sh
kubectl -n example get statefulset cache -o jsonpath='{.spec.template.spec.initContainers[0].image}{"\n"}'
kubectl -n example get pods -l redis.guid.foo/cluster=cache -o custom-columns=NAME:.metadata.name,MANAGER:.spec.initContainers[0].image
```

### The release that makes TLS certificates P-384 and TLS 1.3 only

A `Redis` without `spec.tls` is not affected by this release. The new instance managers start
each server with `tls-protocols TLSv1.3`. The operator applies a
`Certificate` with an ECDSA P-384 key and `rotationPolicy: Always`.

For each `Redis` with `spec.tls`, in this order:

1. Apply the new CRD first. The API server prunes a field that the
   schema does not know, so `spec.tls.minVersion` set before the new
   CRD does nothing.
2. If any client lacks TLS 1.3, set `spec.tls.minVersion: "1.2"` now.
   [Java](https://www.java.com/) 8 before 8u261,
   [OpenSSL](https://www.openssl.org/) before 1.1.1, and
   [Python](https://www.python.org/) linked to either lack it. Such a
   client otherwise fails its handshake as soon as a pod restarts on
   the new release.
3. Move the operator. Its roll restarts every pod, replicas first, so a client
   without TLS 1.3 fails on `ro-uri` and `tls-ro-uri` before it fails
   on the primary.

With an issuer, the operator applies the changed `Certificate`, and
[cert-manager](https://cert-manager.io/) reissues the certificate with
a new P-384 key within seconds. Pods on the old manager load it within
about 10 seconds, with no restart. Open connections keep the old
certificate. A client pinned to RSA cipher suites, or to the old leaf
key or certificate, then fails to connect. Before the upgrade, make
such a client trust the CA and use a cipher suite that ECDSA supports.

### Volume claims of scaled-away instances

Releases before `spec.storage.whenScaled` set every `StatefulSet`'s
`persistentVolumeClaimRetentionPolicy.whenScaled` to `Delete`, so
anything that scaled a `StatefulSet` to zero deleted every claim. A
release with the field applies `spec.storage.whenScaled` to each
`StatefulSet` it reconciles: `Retain`, unless the `Redis` says
`Delete`. The API server allows this change on an existing
`StatefulSet`. The policy is not part of the pod template, so the
change rolls no pod. Check it after the upgrade:

```sh
kubectl -n example get statefulset cache -o jsonpath='{.spec.persistentVolumeClaimRetentionPolicy}{"\n"}'
```

To keep the old behavior, set `spec.storage.whenScaled: Delete` on the
`Redis`.

From this release on, a scale-down with `Retain` lists the instances it
removes in `status.retiredInstances`. A failover skips them until they
follow a primary again, as the
[`troubleshoot`](../troubleshoot/SKILL.md#a-failover) skill describes.
The operator reads this from the role, link, and `Lease` that each
instance manager reports, so a pod still on an older instance manager
is treated the same. Earlier releases deleted the claims of
scaled-away instances, so no claim from before the upgrade needs
listing.

A downgrade to a release before `spec.storage.whenScaled` sets
`whenScaled: Delete` on every `StatefulSet` again and ignores `status.retiredInstances`. The
claims of instances scaled away after the downgrade are then deleted,
and a scale to zero deletes every claim.

### The default server image is the operator's

A `Redis` with an empty `spec.image` runs the operator's
`DEFAULT_REDIS_IMAGE` or `DEFAULT_VALKEY_IMAGE`, such as `redis:8.10.3`
or `valkey/valkey:9.0.7`. Each release sets them in
`deploy/operator.yaml`. When a release, or a
[patch](../install/SKILL.md#choose-the-default-images) in your
kustomization, changes one, every such `Redis` starts a canary rollout
of the new server image. It starts as soon as the restarted operator
reconciles that `Redis`. A release that moves the default rolls the new
server image and the new instance manager together, through the
canary. To choose when the server version changes, set `spec.image` on
each `Redis`.
