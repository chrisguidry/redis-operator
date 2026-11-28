package main

import (
	"net/http"
	"slices"
	"testing"
	"time"
)

// retiredAs is the record of names, each in state.
func retiredAs(state string, names ...string) []RetiredInstance {
	var record []RetiredInstance
	for _, name := range names {
		record = append(record, RetiredInstance{Name: name, State: state})
	}
	return record
}

// setRetired writes status.retiredInstances, as an earlier pass did.
func (h *harness) setRetired(record []RetiredInstance) {
	h.api.update(redisResource, testNamespace, h.name, func(object map[string]any) {
		status, _ := object["status"].(map[string]any)
		if status == nil {
			status = map[string]any{}
		}
		status["retiredInstances"] = toObject(h.t, map[string]any{"r": record})["r"]
		object["status"] = status
	})
}

func (h *harness) retired() []RetiredInstance {
	return h.redis().Status.RetiredInstances
}

// returning is the report of an instance that a scale-up started on a
// retained claim at offset, while its first sync from primary runs.
func (h *harness) returning(name, primary string, offset int64) {
	h.setReport(instanceReport{Name: name, Role: reportReplica, Target: primary, Offset: offset, Following: h.ip(primary), HasData: true})
}

// restartOperator replaces the controller with a new one, as a restart
// of the operator or a new leader does: it keeps nothing in memory from
// the old one, such as the StatefulSet body it applied last.
func (h *harness) restartOperator() {
	h.c = newController(h.api.client, newMetrics("dev"), testImages, h.clock.now, h.log)
	h.c.statusPort = h.port
	h.c.timings.pollTimeout = 200 * time.Millisecond
	h.c.poller = &http.Client{Timeout: h.c.timings.pollTimeout}
	h.running = false
}

// addPod makes the pod of name again, as the StatefulSet does when a
// scale-up brings its ordinal back.
func (h *harness) addPod(name string) {
	h.api.create(podsResource, Pod{
		Metadata: ObjectMeta{Name: name, Namespace: testNamespace, Labels: map[string]string{clusterLabel: h.name, revisionLabel: "rev-1"}},
		Spec:     PodSpec{NodeName: "node-" + name},
		Status:   PodStatus{Phase: "Running", PodIP: h.ip(name)},
	})
}

// scaleToOneWithStorage scales a steady Redis of three instances with
// storage, whose primary is cache-0, down to one, as far as the
// StatefulSet removing cache-1 and cache-2.
func (h *harness) scaleToOneWithStorage(whenScaled string) {
	h.t.Helper()
	h.setStorage(map[string]any{"size": "1Gi", "whenScaled": whenScaled})
	h.steady("cache-0", 3)
	h.pass()
	h.setInstances(1)
	h.scaledAway("cache-1", 100)
	h.scaledAway("cache-2", 100)
	h.pass()
	h.pass()
	mustMatch(h.t, h.replicas(), 1)
	h.api.delete(podsResource, testNamespace, "cache-1")
	h.api.delete(podsResource, testNamespace, "cache-2")
	h.pass()
}

// The StatefulSet keeps the claims of the pods a scale-down removes, and
// a later scale-up starts those instances on them, at the offsets they
// had then. The operator writes their names to status before the
// StatefulSet shrinks, so a crash between the two cannot lose them.
func TestAScaleDownRecordsTheInstancesItRemovesBeforeTheStatefulSetShrinks(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.setStorage(map[string]any{"size": "1Gi"})
	h.steady("cache-0", 3)
	h.pass()
	h.setInstances(1)
	h.scaledAway("cache-1", 100)
	h.scaledAway("cache-2", 100)

	h.pass()
	mustMatch(t, slices.Equal(h.retired(), retiredAs(retiring, "cache-1", "cache-2")), true)
	mustMatch(t, h.replicas(), 3)

	h.pass()
	mustMatch(t, h.replicas(), 1)
	mustMatch(t, slices.Equal(h.retired(), retiredAs(gone, "cache-1", "cache-2")), true)
}

// The pods beyond the new count still run on current data until the
// StatefulSet removes them, so a failover pending while the spec drops
// counts and may name them, as it would without the record.
func TestAFailoverCountsTheInstancesAScaleDownHasNotRemovedYet(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.setStorage(map[string]any{"size": "1Gi"})
	h.failQuorum(3, 1)
	h.setInstances(1)
	h.setReport(detached("cache-1", 90))
	h.setReport(detached("cache-2", 120))

	h.passFor(30*time.Second, 2*time.Second)

	mustMatch(t, h.redis().Status.TargetPrimary, "cache-2")
}

// The holder and the target are the pods a scale-down keeps until the
// ScaleDown switchover moves the role off them, so neither is recorded.
func TestTheRecordNeverNamesTheHolderOrTheTarget(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.setStorage(map[string]any{"size": "1Gi"})
	h.steady("cache-2", 3)
	h.setTarget("cache-2")
	h.pass()

	h.setInstances(2)
	h.pass()

	mustMatch(t, len(h.retired()), 0)
}

// A scale-down raised back before the StatefulSet shrank removed nothing.
func TestARetiringInstanceLeavesTheRecordWhenTheScaleDownIsUndone(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.setStorage(map[string]any{"size": "1Gi"})
	h.steady("cache-0", 3)
	h.pass()
	h.setInstances(1)
	h.pass()
	mustMatch(t, len(h.retired()), 2)

	h.setInstances(3)
	h.pass()

	mustMatch(t, len(h.retired()), 0)
}

func TestAScaleDownRecordsNothingWhenItsClaimsGoWithIt(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		storage map[string]any
	}{
		{"whenScaled Delete", map[string]any{"size": "1Gi", "whenScaled": claimsDelete}},
		{"no storage", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			h := startHarness(t, 3)
			if c.storage != nil {
				h.setStorage(c.storage)
			}
			h.steady("cache-0", 3)
			h.pass()
			h.setInstances(1)
			h.scaledAway("cache-1", 100)
			h.scaledAway("cache-2", 100)

			h.pass()

			mustMatch(t, h.replicas(), 1)
			mustMatch(t, len(h.retired()), 0)
		})
	}
}

// Only the operator's own scale-down records an instance. A scale that
// never reached the StatefulSet, or a scale to zero by something else,
// such as a script that stops the operator first, records nothing, so
// every instance comes back as an ordinary restart does.
func TestAScaleTheOperatorDidNotMakeRecordsNothing(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		change func(h *harness)
	}{
		{"instances lowered and raised between passes", func(h *harness) {
			h.setInstances(1)
			h.setInstances(3)
		}},
		{"the StatefulSet scaled to zero while the operator was stopped", func(h *harness) {
			h.api.update(statefulSetsResource, testNamespace, h.name, func(object map[string]any) {
				object["spec"].(map[string]any)["replicas"] = 0
			})
			h.restartOperator()
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			h := startHarness(t, 3)
			h.setStorage(map[string]any{"size": "1Gi"})
			h.steady("cache-0", 3)
			h.pass()

			c.change(h)
			h.pass()

			mustMatch(t, h.replicas(), 3)
			mustMatch(t, len(h.retired()), 0)
		})
	}
}

// The review's scenario: scale from three to one, the primary takes
// more writes, scale back to three, and the primary dies before the
// returning instances sync. Their offsets are the ones they had when
// they were removed, so a quorum of them would promote stale data, and
// the old primary would discard its newer writes when it rejoined.
func TestAFailoverNeitherCountsNorNamesAnInstanceBackOnARetainedClaim(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.scaleToOneWithStorage(claimsRetain)
	h.steadyAt("cache-0", 1, 5000)
	h.pass()

	h.setInstances(3)
	h.addPod("cache-1")
	h.addPod("cache-2")
	h.returning("cache-1", "cache-0", 100)
	h.returning("cache-2", "cache-0", 100)
	h.pass()
	mustMatch(t, h.replicas(), 3)
	h.silence("cache-0")
	h.passFor(8*time.Second, 2*time.Second)
	h.setReport(detached("cache-1", 100))
	h.setReport(detached("cache-2", 100))
	h.passFor(30*time.Second, 2*time.Second)

	mustMatch(t, h.redis().Status.TargetPrimary, targetPending)
	ready := findReady(t, h.redis())
	mustMatch(t, ready.Reason, "QuorumNotReached")
	want := "0 of the 2 instances a failover needs have detached with their data. " +
		"2 more came back on volumes a scale-down left and have not followed a primary since, so they could lack writes it took while they were gone. " +
		"With fewer, the next primary could lack a write confirmed with WAIT 1. " +
		"To promote the best of them anyway, annotate the Redis with redis.guid.foo/failover-without-quorum=true"
	mustMatch(t, ready.Message, want)
}

func TestARetiredInstanceIsDroppedFromTheRecordOnceItFollowsAPrimary(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.setStorage(map[string]any{"size": "1Gi"})
	h.steady("cache-0", 3)
	h.setRetired(retiredAs(gone, "cache-1", "cache-2"))
	h.returning("cache-2", "cache-0", 100)

	h.pass()

	mustMatch(t, slices.Equal(h.retired(), retiredAs(gone, "cache-2")), true)
}

// A merge patch keeps a field it does not state, so the pass that drops
// the last entry must clear the list, or the stale entry would exclude
// its instance from every later failover.
func TestTheRecordEmptiesWhenItsLastInstanceFollowsAPrimary(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.setStorage(map[string]any{"size": "1Gi"})
	h.steady("cache-0", 3)
	h.setRetired(retiredAs(gone, "cache-2"))

	h.pass()
	mustMatch(t, len(h.retired()), 0)

	h.restartOperator()
	h.pass()
	mustMatch(t, len(h.retired()), 0)
}

// The record is in the Redis's status, so an operator that restarts, or
// a new leader, reads it there.
func TestARestartedOperatorKeepsTheRecord(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.setStorage(map[string]any{"size": "1Gi"})
	h.failQuorum(3, 1)
	h.setReport(detached("cache-1", 90))
	h.setReport(detached("cache-2", 120))
	h.setRetired(retiredAs(gone, "cache-2"))
	h.pass()
	h.restartOperator()

	h.passFor(30*time.Second, 2*time.Second)

	mustMatch(t, h.redis().Status.TargetPrimary, targetPending)
	mustMatch(t, slices.Equal(h.retired(), retiredAs(gone, "cache-2")), true)
}

// An instance that restarted on its own volume, the old primary
// included, is no retired instance, and counts as it always did.
func TestAnInstanceNotInTheRecordCountsAsBefore(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.setStorage(map[string]any{"size": "1Gi"})
	h.setRetired(retiredAs(gone, "cache-5"))
	h.failQuorum(3, 1)
	h.setReport(detached("cache-1", 90))
	h.setReport(detached("cache-2", 120))

	h.passFor(10*time.Second, 2*time.Second)

	mustMatch(t, h.redis().Status.TargetPrimary, "cache-2")
}

// The annotation is a person's word that the writes the failover cannot
// prove are expendable. It still prefers an instance that has synced,
// and names a retired one only when no other answers.
func TestAForcedFailoverPrefersAnInstanceThatIsNotRetired(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		retired []string
		want    string
		event   string
	}{
		{"one of each", []string{"cache-2"}, "cache-1",
			"Warning FailoverForced: cache-1 is the next primary without the quorum: 1 of the 2 instances it needs had detached with their data, so a write only the others held is lost"},
		{"only retired ones", []string{"cache-1", "cache-2"}, "cache-2",
			"Warning FailoverForced: cache-2 is the next primary on a volume a scale-down left, which has not followed a primary since, so it may lack every write since the scale-down"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			h := startHarness(t, 3)
			h.setStorage(map[string]any{"size": "1Gi"})
			h.failQuorum(3, 1)
			h.setReport(detached("cache-1", 90))
			h.setReport(detached("cache-2", 120))
			h.setRetired(retiredAs(gone, c.retired...))
			h.annotate(forceFailoverAnnotation, "true")

			h.passFor(10*time.Second, 2*time.Second)

			mustMatch(t, h.redis().Status.TargetPrimary, c.want)
			mustContainLine(t, h.redisEvents(), c.event)
		})
	}
}

// The shrink and the status write that turns its entries Gone are two
// requests. When the status write fails and the operator restarts, the
// StatefulSet as read still shows the shrink, so a scale-up raised
// before the next pass cannot pass the returning instances off as never
// having left.
func TestEntriesTurnGoneFromTheShrinkAsReadWhenItsStatusWriteFailed(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.setStorage(map[string]any{"size": "1Gi"})
	h.steady("cache-0", 3)
	h.pass()
	h.setInstances(1)
	h.scaledAway("cache-1", 100)
	h.scaledAway("cache-2", 100)
	h.pass()
	mustMatch(t, slices.Equal(h.retired(), retiredAs(retiring, "cache-1", "cache-2")), true)
	h.api.refuseNext("PATCH", redisResource.path(testNamespace, h.name)+"/status", 500, 1)
	h.pass()
	mustMatch(t, h.replicas(), 1)
	mustMatch(t, slices.Equal(h.retired(), retiredAs(retiring, "cache-1", "cache-2")), true)

	h.restartOperator()
	h.setInstances(3)
	h.pass()

	mustMatch(t, slices.Equal(h.retired(), retiredAs(gone, "cache-1", "cache-2")), true)
}

// A stopping instance's link is about to go down, so it proves nothing
// about the next time it starts.
func TestAGoneEntryStaysWhileItsInstanceIsStopping(t *testing.T) {
	t.Parallel()
	h := startHarness(t, 3)
	h.setStorage(map[string]any{"size": "1Gi"})
	h.steady("cache-0", 3)
	h.setRetired(retiredAs(gone, "cache-2"))
	h.setReport(instanceReport{Name: "cache-2", Role: reportReplica, Target: "cache-0", Offset: 100, LinkUp: true, Following: h.ip("cache-0"), HasData: true, Stopping: true})

	h.pass()

	mustMatch(t, slices.Equal(h.retired(), retiredAs(gone, "cache-2")), true)
}
