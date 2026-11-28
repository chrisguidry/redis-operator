package main

import (
	"context"
	"testing"
)

func TestAnInstanceThatRestartsEmptyGivesUpThePrimaryLease(t *testing.T) {
	t.Parallel()
	h := twoInstances(t, "redis")

	h.crash("cache-0")
	h.start("cache-0", "")

	h.waitFor("nobody holds the lease, and cache-0 stays detached", func() bool {
		return h.holder() == "" && h.report("cache-0").Role == reportDetached
	})
	mustMatch(t, h.report("cache-0").HasData, false)
}

// A server with no volume can still leave a snapshot in its data
// directory: a backup's BGSAVE or a replica's sync writes one there. The
// manager reports such an instance as empty after a restart, so its
// server must not load that snapshot and serve the keys in it.
func TestAnInstanceWithNoStorageRestartsWithNoKeys(t *testing.T) {
	t.Parallel()
	for _, engine := range engines {
		t.Run(engine, func(t *testing.T) {
			t.Parallel()
			h := twoInstances(t, engine)
			primary := h.client("cache-0")
			// SAVE refuses while a background save runs, such as the one
			// a replica's sync starts.
			h.waitFor("cache-0 saved a snapshot", func() bool {
				_, err := primary.do(context.Background(), "SAVE")
				return err == nil
			})
			dir := h.instances["cache-0"].dir

			h.crash("cache-0")
			h.start("cache-0", dir)

			h.waitFor("cache-0 answers", func() bool { return h.report("cache-0").Role != reportStarting })
			keys, err := h.client("cache-0").do(context.Background(), "DBSIZE")
			mustSucceed(t, err)
			mustMatch(t, keys, any(int64(0)))
			mustMatch(t, h.report("cache-0").HasData, false)
		})
	}
}

// twoPersistentInstances is twoInstances with storage, so a restarted
// server starts on the data in its directory.
func twoPersistentInstances(t *testing.T) *managerHarness {
	t.Helper()
	h := startManagerHarnessOn(t, startFakeKube(t), "cache", "redis", 2, func(spec *RedisSpec) {
		spec.Storage = &StorageSpec{Size: "1Gi"}
	})
	h.setTarget("cache-0")
	h.start("cache-0", "")
	h.start("cache-1", "")
	h.waitFor("cache-0 streams to cache-1", func() bool {
		return h.report("cache-1").LinkUp && h.report("cache-0").Ready && h.report("cache-0").SyncedReplicas == 1
	})
	h.setCurrentPrimary("cache-0")
	return h
}

// An old primary that comes back on its volume while a failover is
// pending detaches and never follows anyone, and it holds the newest
// data, so its report must be one the failover quorum counts.
func TestAnOldPrimaryThatReturnsOnItsVolumeDuringAFailoverCountsTowardTheQuorum(t *testing.T) {
	t.Parallel()
	h := twoPersistentInstances(t)
	_, err := h.client("cache-0").do(context.Background(), "SET", "newest", "value")
	mustSucceed(t, err)
	dir := h.instances["cache-0"].dir
	h.crash("cache-0")
	h.setTarget(targetPending)

	h.start("cache-0", dir)

	h.waitFor("cache-0 detaches", func() bool { return h.report("cache-0").Role == reportDetached })
	report := h.report("cache-0")
	mustMatch(t, report.HasData, true)
	mustMatch(t, countsTowardQuorum(report), true)
}

// A cold start brings every instance up on its volume, and none can
// sync before a primary exists, so the target takes the Lease on its own
// data.
func TestTheTargetThatStartsOnItsVolumeTakesTheLease(t *testing.T) {
	t.Parallel()
	h := twoPersistentInstances(t)
	dir := h.instances["cache-0"].dir
	h.stopWithoutHandover("cache-1")
	h.crash("cache-0")

	h.start("cache-0", dir)

	h.waitFor("cache-0 is the primary again", func() bool { return h.report("cache-0").Ready })
	mustMatch(t, h.holder(), "cache-0")
	mustMatch(t, h.report("cache-0").HasData, true)
}
