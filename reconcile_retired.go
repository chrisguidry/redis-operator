package main

import "slices"

// Retired instances. With storage.whenScaled Retain, the StatefulSet
// keeps the claim of each pod a scale-down removes, and a later scale-up
// starts that ordinal on it again, at the offset it had when it left.
// That offset says nothing of the writes the primary took since, so a
// failover that counted such instances could reach its quorum on stale
// data alone and promote it, and the old primary would discard its
// newer writes in the full sync when it rejoined.
//
// The operator writes each pod beyond spec.instances to
// status.retiredInstances as Retiring before the StatefulSet shrinks, so
// a crash between the shrink and the status write cannot lose one. A
// Retiring pod still runs on current data and counts toward a failover
// as any other. The entry turns Gone in the pass that scales the
// StatefulSet at or below its ordinal, and a failover neither counts nor
// names a Gone instance that comes back until it has followed a primary
// again. Only the operator's own scale-downs write the record, so an
// instance that restarts on its volume for any other reason, the old
// primary included, counts as it always did.

// recorded reports whether the record names the instance name, in
// either state.
func (s RedisStatus) recorded(name string) bool {
	return slices.ContainsFunc(s.RetiredInstances, func(e RetiredInstance) bool { return e.Name == name })
}

// retiredAway reports whether the instance name left the StatefulSet
// with its claim kept and has not followed a primary since.
func (s RedisStatus) retiredAway(name string) bool {
	return slices.Contains(s.RetiredInstances, RetiredInstance{Name: name, State: gone})
}

// keepsClaimsWhenScaled reports whether a scale-down leaves the claims
// of the pods it removes, so the instances it removes need recording.
func (s RedisSpec) keepsClaimsWhenScaled() bool {
	return s.persistent() && s.whenScaled() == claimsRetain
}

// keepRetired brings the record up to date with this pass: it turns
// Retiring entries at or beyond the StatefulSet's scale, as read or as
// applied, Gone; then it drops a Retiring entry whose scale-down was
// undone, a Gone entry whose instance this poll found following a
// primary or holding the Lease as primary and not stopping, and any
// entry for the holder or the target; and it adds each other pod beyond
// spec.instances that will leave a claim.
func (d *decision) keepRetired() {
	keeps := func(name string) bool { return name == d.holder || name == d.status.TargetPrimary }
	var kept []RetiredInstance
	for _, e := range d.status.RetiredInstances {
		report, ok := d.st.fresh(e.Name, d.polled, 0)
		// The scale as read shows a shrink whose status write failed,
		// even after a restart, and the scale applied shows this pass's.
		if e.State == retiring && ordinal(e.Name) >= min(d.current, d.scale) {
			e.State = gone
		}
		switch {
		case keeps(e.Name):
			continue
		case e.State == retiring && d.staysAfterScaling(e.Name):
			continue
		case e.State == gone && ok && !report.Stopping && (report.LinkUp || report.Role == reportPrimary && report.HoldsLease):
			continue
		}
		kept = append(kept, e)
	}
	if d.r.Spec.keepsClaimsWhenScaled() {
		for name := range d.pods {
			if d.staysAfterScaling(name) || keeps(name) || slices.ContainsFunc(kept, func(e RetiredInstance) bool { return e.Name == name }) {
				continue
			}
			state := retiring
			if ordinal(name) >= min(d.current, d.scale) {
				state = gone
			}
			kept = append(kept, RetiredInstance{Name: name, State: state})
		}
	}
	slices.SortFunc(kept, func(a, b RetiredInstance) int { return ordinal(a.Name) - ordinal(b.Name) })
	d.status.RetiredInstances = kept
}

// recordedBeforeShrinking reports whether every pod beyond
// spec.instances that will leave a claim, other than the holder and
// the target, which the StatefulSet keeps, is already in the record as
// read.
func recordedBeforeShrinking(r *Redis, pods map[string]Pod, holder string) bool {
	if !r.Spec.keepsClaimsWhenScaled() {
		return true
	}
	for name := range pods {
		if ordinal(name) >= r.Spec.instances() && name != holder && name != r.Status.TargetPrimary && !r.Status.recorded(name) {
			return false
		}
	}
	return true
}
