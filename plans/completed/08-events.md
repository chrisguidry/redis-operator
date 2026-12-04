# 08, Events

Built on 2026-11-02. Recorded on 2026-12-04 from
`plans/completed/01-high-availability.md`, section "Events". The test
results were not recorded.

## Events

The operator posts a Kubernetes Event for each decision a person wants
to read in `kubectl describe redis`, beside the log line it already
writes. A condition says what is true now, an Event what just
happened, and the log keeps the detail.

On a `Redis`, it posts one Event for each condition transition: a
condition that is new, or whose status or reason changed. A condition
whose message alone changed, such as the count of ready instances, did
not transition. The Event's reason is the condition's reason, and its
message is `<Type> is <Status>: <message>`. It also posts one Event for
each action: `FailoverStarted` with the instance and why,
`PrimaryChosen` with its offset, `FailoverForced`, `AllInstancesEmpty`,
`SwitchoverStarted` with its cause (`PodDeleted`, `NodeCordoned`,
`ScaleDown`, or `Rollout`) in words, `SwitchoverDone`,
`RolloutStarted`, `RollingInstance` for each pod it deletes,
`CanaryPromoted`, `CanaryRolledBack`, `RolloutCompleted`,
`RolloutReverted`, `ReplicaModeStarted`, `PromotionStarted`, and
`BackupDeleted` for each Backup retention deletes. On a `Backup` it
posts `Started`, `Completed`, and `Failed`, and on a `ScheduledBackup`
`BackupCreated`.

A transition to a condition's bad state is a Warning: `Ready` False,
`DataLost`, `SwitchoverFailed`, and `RolloutFailed` True, and
`SourceReachable` and `Adopted` False. `Ready` False with
`InstancesNotReady` is Normal, because each pod of a rollout restarts
that way, and so is `NoPrimary` before the first primary took the
Lease, because each new `Redis` starts that way. A failover, the
instances all restarting empty, and a canary rolled back are Warnings.

The decisions of a pass post their Events, write their log lines, and
increment `redis_operator_failovers_total` and
`redis_operator_switchovers_total` only after the status write lands.
A write that a newer version refused, or that failed, lands nothing,
and the next pass decides again, so a record made earlier could tell of
a decision that never took effect, and count it once for each pass that
tried it. The pod deletes of a rollout post at once,
because the delete happened whatever the status write does.

An instance manager writes a Backup's end, so the operator learns of it
from the phase, and remembers the phase it last saw of each Backup. A
Backup it first sees after it starts is remembered without an Event, so
a restarted operator does not post again each Backup that finished
before it. This memory decides only Events.

The Events are core/v1, as liken's `kubernetes/events` package writes
them, with `reportingComponent` `redis-operator` and the pod's name as
`reportingInstance`, and no `eventTime`, so the API server does not
apply the stricter checks of events.k8s.io/v1. A post never slows or
fails a pass: it puts the Event on a bounded queue and returns, and one
goroutine writes the queue, each request under a timeout. A full queue
drops the Event, and the first drop is logged. A write that fails is
sent again, and after the last attempt the operator logs one line until
a write succeeds again. An Event in a namespace that is gone or being
deleted is dropped with no log line. A repeat of the same Event on the
same object within 10 minutes patches `count` and `lastTimestamp` on
the Event already written, as client-go's recorder does, so a
condition that flaps prints one line, such as `(x12 over 8m)`, and
writes no new object. The API server deletes an Event an hour after its
last write, so the conditions and the status, not the Events, hold
what must last. The operator needs `create` and `patch` on `events`.
