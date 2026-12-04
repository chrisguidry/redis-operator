# 11, TLS

Built on 2026-11-02; the P-384 key and the TLS 1.3 default were built on
2026-12-03. Recorded on 2026-12-04 from
`plans/completed/01-high-availability.md`, section "TLS". The tests are
in that plan's section "Tests", and their results were not recorded.

## TLS

```yaml
spec:
  tls:
    issuerRef: {name: ca, kind: ClusterIssuer}   # or secret: cache-tls
    plaintext: false                              # default false
```

`tls` names either a cert-manager issuer or a Secret the user keeps,
with the keys `tls.crt`, `tls.key`, and `ca.crt`, not both.

### Certificates

With `issuerRef`, the operator applies a cert-manager Certificate
`<name>-tls`, owned by the `Redis`, whose Secret is `<name>-tls`. It
covers `<name>-rw` and `<name>-ro` as a short name, with the
namespace, with `.svc`, and with `.svc.cluster.local`, every pod's
headless name through `*.<name>-nodes` in the same forms, and
`127.0.0.1`, for `redis-cli` in the container. `kind` is `Issuer` (the
default) or `ClusterIssuer`. The issuer has to sign names inside the
cluster, as a CA or a Vault issuer does; an ACME issuer cannot.
Removing `tls`, or moving to `secret`, deletes the Certificate.

cert-manager is not needed to install the operator or to run a
`Redis` without `issuerRef`. A `Redis` that names one where
cert-manager is missing gets no Certificate. The operator logs the
failed apply with a hint, and the rest of the pass goes on, so a
running `Redis` keeps failing over while cert-manager is down. Its new
pods wait for the Secret. The operator's ClusterRole has `create`,
`patch`, and `delete` on `certificates.cert-manager.io`, which grants
nothing where the group does not exist.

A user's own Secret must cover the names its clients dial. Neither
engine checks a peer's name when it replicates, so the instances only
need the chain to verify against `ca.crt`.

### Ports

TLS is served on port 6380, named `redis-tls`, on the pods and on every
Service, beside the plaintext port 6379. `tls-auth-clients` is `no`:
clients authenticate with a password, not a client certificate.

With `plaintext: false`, the instance manager closes port 6379 with
`CONFIG SET port 0`, but only while every pod of the `Redis` serves
TLS. While any pod does not, as during the roll that turns TLS on or
off, it serves 6379 too. A replica on the old revision has no
certificate and no CA, and must still reach the primary, and an old
primary's `FAILOVER` must still reach a new replica. The manager reads
which pods serve TLS from the annotation `redis.guid.foo/tls` on each
pod, which the pod template sets, so a pod's annotation always matches
how its manager configured its server. `plaintext` is read from the
spec at run time, so changing it rolls nothing. Closing a port at run
time needs Redis 7 or Valkey 7.2 or later.

### Replication and the operator's connections

An instance manager replicates over TLS from a peer when its own pod
and the peer's both serve TLS, and over plaintext otherwise. It sets
`tls-replication` to match and names the peer's TLS port, before every
`REPLICAOF` and `FAILOVER TO`. A holder in replica mode follows its
source over plaintext; a source that requires TLS is not supported.

The instance manager connects to its own server over TLS when its pod
serves TLS, and verifies the chain against `ca.crt` without checking
the name, as the servers do: it dials its own pod's IP, which no
certificate from cert-manager names. The exporter reads
`rediss://127.0.0.1:6380` with `-skip-tls-verification`: the
connection never leaves the pod's network namespace, and verifying it
would only add a way for the exporter to fail. The operator connects
to no instance's server.

### Certificate key and protocol versions

The Certificate asks for an ECDSA P-384 key with `rotationPolicy:
Always`, so each renewal makes a new key. The servers' `tls-protocols`
is `TLSv1.3` by default, and `TLSv1.2 TLSv1.3` with `spec.tls.minVersion:
"1.2"`. A server that starts writes the value into its configuration
file, so a pod that restarts, as every pod does when the operator
upgrades, serves it from the start. The manager also reads `minVersion`
from the spec at run time and applies a change to a running server with
`CONFIG SET tls-protocols`, so changing it restarts nothing. The manager's own client dials only its own pod's
server and requires TLS 1.3. The exporter on loopback is a Go program
and negotiates 1.3.

### Certificate rotation

The instance manager reads the Secret through the API server, writes
`tls.crt`, `tls.key`, and `ca.crt` to `/manager/tls/`, each by a
rename, and starts the server pointed at them. On each step it reads
the Secret again, and when it changed, it writes the files and runs
`CONFIG SET tls-cert-file ... tls-key-file ... tls-ca-cert-file ...`,
which makes both engines load the files again, even at the same paths.
New connections get the new certificate, and open ones keep the one
they started with. The manager also trusts the new `ca.crt` from then
on. Nothing restarts.

The Secret is read through the API rather than mounted, because the
kubelet updates a mounted Secret only after up to a minute, and
because a pod waiting for a missing volume says nothing in its
`Redis`'s logs. A manager whose Secret is missing logs that it waits
for it, and starts its server once it appears.

### The connection Secret

With TLS, `<name>-app` also holds `tls-port`, `tls-uri`, and
`tls-ro-uri`, with `rediss://` and port 6380. While `plaintext` is
true, `port`, `uri`, and `ro-uri` stay on 6379. With `plaintext:
false` they equal the TLS keys, since 6379 is closed. The operator
rewrites these keys whenever `tls` changes, and keeps the password.
`<name>-app` holds no CA: a client trusts the issuer's CA, and must
not mount the server's Secret, which holds its private key.

### Turning TLS on for an existing Redis

Adding `tls` changes the pod template, so every pod rolls once, and
replication keeps working throughout by the rule in "Ports". Clients
that read `uri` move to `rediss://` at once if `plaintext` is false. To
move them over without an outage:

1. Set `tls` with `plaintext: true`, and wait for the roll.
2. Point the clients at `tls-uri` with the CA.
3. Set `plaintext: false`, which closes 6379 within a step and rolls
   nothing.

Removing `tls` rolls the pods back, and each one reopens 6379 as soon
as it sees a pod without TLS.
