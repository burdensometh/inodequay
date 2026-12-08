package lanes

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

// Group rotation coordinates several partitions into one maintenance plan.
//
// The protocol has three rounds, every round running as a job on the affected
// lane's serial queue so that publication stays ordered with admitted writes:
//
//  1. Prepare: each member validates its fence and selects the live replacement
//     by its exact (device, inode) identity. The candidate is opened and pinned
//     with a hard link under objects/<partition>/, so a later rename of the
//     live pathname cannot change which file the plan selected.
//  2. All-clear: every member re-verifies that the live path still resolves to
//     its pinned candidate and that the installed generation extent matches
//     the durable prefix. The commit barrier opens only after every member
//     passes; any failure aborts the whole plan before a single generation
//     frame is appended.
//  3. Publish: each member re-checks identity once more and durably appends its
//     generation publication, then swaps its active descriptor.
//
// A plan never re-resolves the live path to adopt a file that appeared after
// selection: a candidate whose identity changed invalidates the group.

type GroupRotationItem struct {
	Name               string
	ExpectedGeneration uint64
}

type GroupRotation struct {
	Ticket string
	Items  []GroupRotationItem
}

type GroupRotationPart struct {
	Partition string
	Changed   bool
	State     receipt.State
	Err       error
}

type GroupRotationOutcome struct {
	Ticket string
	Parts  []GroupRotationPart
}

// GroupPlan is a prepared, identity-pinned group rotation. It is either
// committed as a coordinated group or aborted, releasing every pin.
type GroupPlan struct {
	ticket  string
	group   *Group
	members []*groupMember
	settled bool
}

type groupMember struct {
	index int
	item  GroupRotationItem
	lane  *Lane

	cand  *spool.Object
	state receipt.State
}

// RotateGroup runs the full prepare-and-commit protocol and returns the
// terminal per-partition outcome on a buffered channel. The returned channel
// is closed once the plan settles.
func (g *Group) RotateGroup(in GroupRotation) (<-chan GroupRotationOutcome, error) {
	items, err := validateGroupItems(g, in)
	if err != nil {
		return nil, err
	}
	in.Items = items
	out := make(chan GroupRotationOutcome, 1)
	go func() {
		defer close(out)
		plan, parts, perr := g.PrepareRotation(in)
		if perr != nil {
			out <- GroupRotationOutcome{Ticket: in.Ticket, Parts: parts}
			return
		}
		out <- GroupRotationOutcome{Ticket: in.Ticket, Parts: plan.Commit()}
	}()
	return out, nil
}

// PrepareRotation selects and pins every candidate. When any member cannot be
// prepared, all pins are released and the returned parts carry the root cause
// for each member (successful members are marked rolled back).
func (g *Group) PrepareRotation(in GroupRotation) (*GroupPlan, []GroupRotationPart, error) {
	items, err := validateGroupItems(g, in)
	if err != nil {
		return nil, nil, err
	}
	plan := &GroupPlan{ticket: in.Ticket, group: g, members: make([]*groupMember, 0, len(items))}
	parts := make([]GroupRotationPart, len(items))

	type prepReply struct {
		cand  *spool.Object
		state receipt.State
		err   error
	}
	chans := make([]chan prepReply, len(items))
	for i, item := range items {
		lane, lerr := g.Lane(item.Name)
		m := &groupMember{index: i, item: item, lane: lane}
		plan.members = append(plan.members, m)
		parts[i].Partition = item.Name
		ch := make(chan prepReply, 1)
		chans[i] = ch
		if lerr != nil {
			ch <- prepReply{err: lerr}
			close(ch)
			continue
		}
		job := func() {
			cand, state, perr := lane.prepareGroupCandidate(in.Ticket, item.ExpectedGeneration)
			ch <- prepReply{cand: cand, state: state, err: perr}
			close(ch)
		}
		if eerr := lane.enqueue(job); eerr != nil {
			ch <- prepReply{err: eerr}
			close(ch)
		}
	}

	rootCause := error(nil)
	prepared := 0
	for i, ch := range chans {
		reply := <-ch
		m := plan.members[i]
		parts[i].State = reply.state
		if reply.err != nil {
			parts[i].Err = reply.err
			if rootCause == nil {
				rootCause = reply.err
			}
			continue
		}
		m.cand = reply.cand
		m.state = reply.state
		prepared++
	}
	if prepared != len(items) {
		// Roll back every candidate that this plan managed to pin.
		var cleanupErrs []error
		for i, m := range plan.members {
			if m.cand == nil {
				continue
			}
			if cerr := releaseGroupCandidate(m.lane, m.cand); cerr != nil {
				cleanupErrs = append(cleanupErrs, fmt.Errorf("release %s candidate: %w", m.item.Name, cerr))
			}
			m.cand = nil
			if parts[i].Err == nil {
				parts[i].Err = errors.Join(ErrGroupRolledBack, rootCause)
			}
		}
		return nil, parts, errors.Join(append([]error{fmt.Errorf("group rotation prepare failed: %w", rootCause)}, cleanupErrs...)...)
	}
	return plan, parts, nil
}

// Commit runs the coordinated all-clear barrier and publication round.
// Exactly one of the returned parts per member is terminal.
func (p *GroupPlan) Commit() []GroupRotationPart {
	parts := make([]GroupRotationPart, len(p.members))
	for i, m := range p.members {
		parts[i].Partition = m.item.Name
		parts[i].State = m.state
	}
	if len(p.members) == 0 || p.settled {
		return parts
	}
	p.settled = true
	barrier := newGroupCommitBarrier(len(p.members))

	type commitReply struct {
		changed bool
		state   receipt.State
		err     error
	}
	chans := make([]chan commitReply, len(p.members))
	enqueued := make([]bool, len(p.members))
	for i, m := range p.members {
		ch := make(chan commitReply, 1)
		chans[i] = ch
		job := func() {
			changed, state, err := m.lane.commitGroupMember(m, barrier, p.ticket)
			ch <- commitReply{changed: changed, state: state, err: err}
			close(ch)
		}
		if err := m.lane.enqueue(job); err != nil {
			ch <- commitReply{err: err}
			close(ch)
			barrier.cancel(err)
			continue
		}
		enqueued[i] = true
	}

	for i, ch := range chans {
		reply := <-ch
		m := p.members[i]
		parts[i].Changed = reply.changed
		if reply.state.Generation.Number != 0 {
			parts[i].State = reply.state
		}
		parts[i].Err = reply.err
		if !enqueued[i] && m.cand != nil {
			// The commit job never ran (queue admission failed); release the pin.
			_ = releaseGroupCandidate(m.lane, m.cand)
			m.cand = nil
		}
	}
	return parts
}

// Abort releases every selected candidate without publishing anything.
func (p *GroupPlan) Abort() []GroupRotationPart {
	parts := make([]GroupRotationPart, len(p.members))
	for i, m := range p.members {
		parts[i].Partition = m.item.Name
		if m.cand != nil {
			_ = releaseGroupCandidate(m.lane, m.cand)
			m.cand = nil
		}
		m.lane.setPhase("idle", 0, "")
		parts[i].Err = ErrGroupRolledBack
	}
	p.settled = true
	return parts
}

func validateGroupItems(g *Group, in GroupRotation) ([]GroupRotationItem, error) {
	if in.Ticket == "" {
		return nil, ErrBadTicket
	}
	if len(in.Items) == 0 {
		return nil, fmt.Errorf("%w: at least one partition is required", ErrGroupInvalid)
	}
	if len(in.Items) > MaxPartitions {
		return nil, fmt.Errorf("%w: at most %d partitions", ErrGroupInvalid, MaxPartitions)
	}
	items := slices.Clone(in.Items)
	seen := make(map[string]struct{}, len(items))
	for i := range items {
		name := items[i].Name
		if !spool.NameOK(name) {
			return nil, fmt.Errorf("%w: invalid partition %q", ErrGroupInvalid, name)
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("%w: repeated partition %q", ErrGroupInvalid, name)
		}
		seen[name] = struct{}{}
		if _, err := g.Lane(name); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(items, func(a, b GroupRotationItem) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})
	return items, nil
}

func releaseGroupCandidate(lane *Lane, candidate *spool.Object) error {
	if candidate == nil {
		return nil
	}
	closeErr := candidate.Close()
	removeErr := lane.paths.RemovePin(candidate.Number)
	return errors.Join(closeErr, removeErr)
}

// prepareGroupCandidate runs on the partition's serial queue and performs the
// select-and-pin phase for one group member.
func (l *Lane) prepareGroupCandidate(ticket string, expected uint64) (*spool.Object, receipt.State, error) {
	state := l.ledger.State()
	if expected != 0 && expected != state.Generation.Number {
		return nil, state, fmt.Errorf("%w: now %d", ErrStale, state.Generation.Number)
	}
	if err := l.failed(); err != nil {
		return nil, state, err
	}
	if state.Generation.Number >= receipt.MaxGenerations {
		return nil, state, receipt.ErrExhausted
	}
	l.setPhase("rotation_group_prepare", state.Generation.Number+1, ticket)
	path, err := l.paths.InspectLive()
	if err != nil {
		return nil, state, err
	}
	if path.Kind != "regular" {
		return nil, state, fmt.Errorf("%w: %s", spool.ErrPath, path.Kind)
	}
	if path.Identity == state.Generation.Identity {
		return nil, state, fmt.Errorf("%w: live path already belongs to generation %d", ErrNoChange, state.Generation.Number)
	}
	if l.ledger.HasIdentity(path.Identity) {
		return nil, state, spool.ErrIdentity
	}
	candidate, err := l.paths.Prepare(state.Generation.Number + 1)
	if err != nil {
		return nil, state, err
	}
	if err := l.paths.VerifyCandidate(candidate); err != nil {
		return nil, state, errors.Join(err, releaseGroupCandidate(l, candidate))
	}
	size, err := l.active.Stat()
	if err != nil {
		return nil, state, errors.Join(err, releaseGroupCandidate(l, candidate))
	}
	if size != state.Offset {
		dataErr := fmt.Errorf("%w: current generation changed size before group rotation", spool.ErrData)
		return nil, state, l.fail(errors.Join(dataErr, releaseGroupCandidate(l, candidate)))
	}
	return candidate, state, nil
}

// commitGroupMember runs on the partition's serial queue. It performs the
// all-clear verification, joins the group barrier and, once every member is
// clear, publishes the pinned candidate.
func (l *Lane) commitGroupMember(m *groupMember, barrier *groupCommitBarrier, ticket string) (bool, receipt.State, error) {
	l.setPhase("rotation_group_commit", m.cand.Number, ticket)
	defer l.setPhase("idle", 0, "")
	rollback := func(cause error) (bool, receipt.State, error) {
		cleanup := releaseGroupCandidate(l, m.cand)
		barrier.arrive(cause)
		return false, l.ledger.State(), errors.Join(cause, cleanup)
	}

	state := l.ledger.State()
	if m.item.ExpectedGeneration != 0 && m.item.ExpectedGeneration != state.Generation.Number {
		return rollback(fmt.Errorf("%w: now %d", ErrStale, state.Generation.Number))
	}
	if m.cand.Number != state.Generation.Number+1 {
		return rollback(fmt.Errorf("%w: candidate generation %d does not follow published %d",
			spool.ErrIdentity, m.cand.Number, state.Generation.Number))
	}
	if err := l.paths.VerifyCandidate(m.cand); err != nil {
		return rollback(err)
	}
	size, err := l.active.Stat()
	if err != nil {
		return rollback(err)
	}
	if size != state.Offset {
		dataErr := fmt.Errorf("%w: current generation changed size before group commit", spool.ErrData)
		return rollback(l.fail(dataErr))
	}

	g := receipt.Generation{
		Number:      m.cand.Number,
		Identity:    m.cand.Identity,
		After:       state.Through,
		PublishedAt: time.Now().UTC().Format(time.RFC3339Nano),
		RequestID:   ticket,
	}
	barrier.arrive(nil)
	if !barrier.wait() {
		// A sibling member failed its all-clear; release this pin and keep
		// the lane on its original generation.
		root := barrier.rootError()
		cleanup := releaseGroupCandidate(l, m.cand)
		return false, l.ledger.State(), errors.Join(ErrGroupRolledBack, root, cleanup)
	}

	// Final identity check immediately before the durable publication. The
	// pinned inode is what gets published; a swapped live name is never adopted.
	if err := l.paths.VerifyCandidate(m.cand); err != nil {
		return false, l.ledger.State(), errors.Join(err, releaseGroupCandidate(l, m.cand))
	}
	changed, err := l.publishCandidate(m.cand, g)
	if err != nil {
		// publishCandidate closed the handle on ledger failure and kept the
		// pin so replay can adjudicate the authoritative generation.
		return false, l.ledger.State(), err
	}
	return changed, l.ledger.State(), nil
}

// groupCommitBarrier is the all-or-nothing commit rendezvous: every member
// completes its pre-publication verification before any member is allowed to
// append its generation frame.
type groupCommitBarrier struct {
	mu      sync.Mutex
	once    sync.Once
	release chan struct{}
	total   int
	arrived int
	aborted bool
	rootErr error
}

func newGroupCommitBarrier(total int) *groupCommitBarrier {
	return &groupCommitBarrier{total: total, release: make(chan struct{})}
}

func (b *groupCommitBarrier) closeRelease() {
	b.once.Do(func() { close(b.release) })
}

func (b *groupCommitBarrier) arrive(err error) {
	b.mu.Lock()
	if err != nil && !b.aborted {
		b.aborted = true
		b.rootErr = err
	}
	b.arrived++
	shouldClose := b.arrived == b.total
	b.mu.Unlock()
	if shouldClose {
		b.closeRelease()
	}
}

func (b *groupCommitBarrier) cancel(err error) {
	b.mu.Lock()
	if !b.aborted {
		b.aborted = true
		b.rootErr = err
	}
	b.mu.Unlock()
	b.closeRelease()
}

func (b *groupCommitBarrier) wait() bool {
	<-b.release
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.aborted
}

func (b *groupCommitBarrier) rootError() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rootErr
}
