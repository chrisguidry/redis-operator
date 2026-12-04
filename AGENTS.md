# Working on redis-operator

This file is for changing redis-operator: the `Redis`, `Backup`, and
`ScheduledBackup` resources, and the operator that runs
[Redis](https://redis.io/) and [Valkey](https://valkey.io/) from them.
`README.md` says what it does and how to install it, `skills/` says
how to use it, and `plans/00-design.md` is the design.

Plans are in `plans/`. Read `plans/README.md` before you add, build, or
close one.

## Layout

The operator is one flat [Go](https://go.dev/) `package main`, with
files grouped by prefix. It talks to the
[Kubernetes](https://kubernetes.io/) API over HTTP, with no
[client-go](https://github.com/kubernetes/client-go) and no controller
framework. The one binary is both the operator and the instance manager
that runs in every Redis pod. With no argument it runs the operator.
Its other commands are `manager`, `install DIR`, and `version`.

- `api_*.go`: the Go types of the resources the operator reads and
  writes. `api_redis.go` has the defaults of a spec. The schemas in
  `deploy/*-crd.yaml` are written by hand, and `api_redis_crd_test.go`
  checks them against the types and against the API server's rules.
- `kube_*.go`, `leader.go`: the operator's Kubernetes API client,
  watches and their stores, and leader election.
- `reconcile*.go`, `children.go`: the operator's loop and decisions.
  `reconcile_redis.go` decides failover, switchover, and rolling
  changes. `reconcile_backup.go`, `reconcile_replica.go`, and
  `reconcile_rollout.go` decide backups, replica mode, and image
  rollouts. `children.go` builds the objects each `Redis` owns.
- `manager*.go`, `redis_conn.go`: the instance manager. `manager.go` is
  its step loop and status endpoints, and `manager_lease.go` is the
  primary `Lease`. `manager_server.go` sets the server's configuration
  and changes its role. `manager_backup.go` takes snapshots and restores
  them, and `manager_replica.go` runs replica mode. `redis_conn.go` is
  its client for [RESP](https://redis.io/docs/latest/develop/reference/protocol-spec/).
- `s3.go`, `backup_target.go`: the S3 client, and the volume store with
  the interface both stores share.
- `hosts.go`: qualifies a host name of one label, such as `store`, as
  a `Service` in the `Redis`'s namespace.
- `cron.go`: the cron parser.
- `metrics.go`: the operator's [Prometheus](https://prometheus.io/)
  metrics, prefixed `redis_operator_`.
- `deploy/`: the [kustomize](https://kustomize.io/) base that a
  consumer takes, with the CRDs, the operator's RBAC, and its
  `Deployment`. `deploy/examples/` has a sample `Redis`.
- `e2e/`: the end-to-end scripts.
- `skills/`: one [Agent Skill](https://agentskills.io/) for each task
  a user does with the operator, at `skills/<name>/SKILL.md`.
  `.claude-plugin/` and `plugin.json` make the repository a plugin
  marketplace that installs them, for
  [Claude Code](https://claude.com/product/claude-code) and for
  [Codex](https://github.com/openai/codex). Run
  `claude plugin validate .` after a change to a manifest.

## Conventions

- A change to what the operator does, such as a field, a default, a
  port, a condition reason, or a command, changes the text in `skills/`
  and `README.md` that describes it, in the same commit.
- The operator is level-triggered. It keeps no state that the API
  server does not hold, except the times of events, such as when each
  instance manager last answered. Those times are in `redisState` in
  `reconcile.go` and each Redis's poller in `reconcile_poll.go`.
- The instance manager also keeps the UIDs of the `Backup` resources
  it uploaded, and the `min-replicas-to-write` its server runs.
  `plans/completed/06-the-instance-manager.md` says why.
- Each decision is a write to a status field, made with the
  `resourceVersion` the pass read, so a stale pass fails.
- The operator makes children with server-side apply. It skips a write
  when the body equals what it applied last.
- Timings are fields of `timings` and `managerConfig`, so a test can
  shorten them. The two canary timings also come from the environment.
- A fault that repeats on every pass writes one log line, through
  `lineLog` in `reconcile_log.go`.
- A fact that two places must agree on has one definition. The defaults
  of a spec are methods on `RedisSpec`, and both the operator and the
  instance managers call them.

## Tests

Write the failing test first. Tests run against fakes of the real
servers, and against real Redis, Valkey, and
[SeaweedFS](https://github.com/seaweedfs/seaweedfs) processes. Do not
add mocks. A test file sits beside the file it tests.

- `kube_server_test.go` has `fakeKube`, a fake API server that keeps
  the rules the reconciler depends on.
- `reconcile_harness_test.go` has the harness that runs a controller on
  a clock the test moves.

`make test` copies `redis-server`, `valkey-server`, and `weed` into
`.servers/`, out of the images the operator runs by default, and puts
them on the tests' `PATH`. This needs [Docker](https://www.docker.com/).
To run `go test` by hand, run `make servers` once and add `.servers` to
`PATH`.

`make test` runs `gofmt`, a check that every package has a test file,
`go vet`, `go test -race`, a coverage gate, and `kubectl kustomize
deploy`. `.testcoverage.yml` sets the coverage floor, and the
`Makefile` pins the toolchain it measures on. CI runs the same gate as
three parallel jobs: `make lint`, `make test-race`, and `make
test-coverage`.

`make e2e` is not part of `make test`, and it needs Docker and
`kubectl`. It builds the operator image from this checkout and starts a
[k3s](https://k3s.io/) cluster of four nodes in Docker. Then it runs a
Redis of three instances under a writer that confirms each write with
`WAIT 1`. The scenarios kill, drain, freeze, partition, back up, adopt,
and upgrade it, and each one checks that no confirmed write was lost.

- Set `ENGINE=redis`, the default, or `ENGINE=valkey`.
- A run takes up to 30 minutes. It keeps its working files in `.e2e/`
  and removes its containers on exit.
- `e2e/run.sh` groups the scenarios into shards. `SHARD=scale make e2e`
  runs one shard on its own cluster. CI runs one job for each shard and
  engine.

## Privacy

This repository is public. Use example.com and example.net for hosts in
examples and tests, and keep the names of real hosts and services out
of it.

## How work lands

`main` keeps a linear history, and nobody force-pushes or deletes it.
Its one required check is the `All checks passed` job of `ci.yaml`,
which needs every other job of that workflow.

- The maintainer pushes to `main` directly, or merges a pull request,
  squashed, with the number in the title.
- Any other pull request merges only once that job passes.
- `dependabot-auto-merge.yaml` turns on auto-merge for
  [Dependabot](https://docs.github.com/en/code-security/dependabot)'s
  patch and minor updates. A major update waits for a person.

`chrisguidry/.github` sets these rules and writes `dependabot.yml`. Do
not edit that file here.

## Releases

Versions are calendar versions, `yyyy.mm.dd-nnn`. `nnn` is a
three-digit serial within the day, starting at `001`. To find the next
number, list the day's tags:

```sh
git tag -l "$(date +%Y.%m.%d)-*"
```

A tag is the bare version, lightweight, not annotated.

A pushed tag is a release. `release.yaml` waits for the `ci.yaml` run
of the same commit to pass. Then it runs `docker buildx bake --push`,
which builds and pushes `ghcr.io/chrisguidry/redis-operator` with
provenance and an SBOM, tagged with the version and with `:latest`.

`docker-bake.hcl` has the platforms, the tags, and the OCI labels and
annotations of the image. `docker buildx bake --load` on a workstation
builds the same image. A change to a label or an annotation goes in
that file, not in the `Dockerfile`.

A push to `main` is a development build. Its version is the most recent
release tag plus a suffix: `2026.09.27-001-dev-003-abcdef01` is three
commits past `2026.09.27-001`, at commit `abcdef01`. A development build
never moves `:latest`.
