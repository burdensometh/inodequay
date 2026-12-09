package ingress

import "testing"

func TestObservationBudgetReservesDiskCapacity(t *testing.T) {
	b := newObservationBudget(4)
	// The whole ceiling is available to disk readers when nothing else runs.
	releaseA, ok := b.acquire(diskObservation)
	if !ok {
		t.Fatal("first disk reader refused")
	}
	releaseB, ok := b.acquire(diskObservation)
	if !ok {
		t.Fatal("second disk reader refused")
	}
	releaseA()
	releaseB()

	// Waiters may never consume the share held back for disk reads.
	waiters := 2
	for i := 0; i < waiters; i++ {
		if _, ok := b.acquire(waitObservation); !ok {
			t.Fatalf("waiter %d refused", i)
		}
	}
	if _, ok := b.acquire(waitObservation); ok {
		t.Fatal("waiter exceeded the reserved-for-waiters share")
	}
	for i := 0; i < waiters; i++ {
		if _, ok := b.acquire(diskObservation); !ok {
			t.Fatalf("disk reader %d starved by waiters", i)
		}
	}
	if _, ok := b.acquire(diskObservation); ok {
		t.Fatal("combined occupancy exceeded the configured ceiling")
	}
}

func TestObservationBudgetReleaseIsIdempotent(t *testing.T) {
	b := newObservationBudget(2)
	release, ok := b.acquire(waitObservation)
	if !ok {
		t.Fatal("waiter refused")
	}
	release()
	release() // a second release must not corrupt the accounting
	release2, ok := b.acquire(waitObservation)
	if !ok {
		t.Fatal("slot was not returned exactly once")
	}
	release2()
	releaseDisk, ok := b.acquire(diskObservation)
	if !ok {
		t.Fatal("disk reserve unusable after waiter release")
	}
	releaseDisk()
}
