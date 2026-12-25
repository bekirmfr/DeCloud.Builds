package main

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net/http"
	"net/url"
	"sync"
	"time"

	"crypto/rand"
)

// ═══════════════════════════════════════════════════════════════════
// Block lists between stores: only what changed
// ═══════════════════════════════════════════════════════════════════
//
// Stores read each other's list of a VM again and again, and little of it changes. The
// reader says which state of the list it has and gets the changes since then. If the two
// don't match afterwards, or the other side doesn't know that state any more, it gets the
// whole list.

// What a list says about a block. Gone is only said to those who still have it.
const (
	markGone  = '-'
	markHeld  = 'h' // ownerAnswer.CIDs
	markSpare = 's' // ownerAnswer.CIDs and Spare
	markOlder = 'o' // ownerAnswer.Older
)

type marks map[string]byte

func marksOf(a ownerAnswer) marks {
	m := make(marks, len(a.CIDs)+len(a.Older))
	for _, c := range a.Older {
		m[c] = markOlder
	}
	for _, c := range a.CIDs {
		m[c] = markHeld
	}
	for _, c := range a.Spare {
		m[c] = markSpare
	}
	return m
}

func (m marks) writeTo(a *ownerAnswer) {
	a.CIDs, a.Spare, a.Older, a.Gone = nil, nil, nil, nil
	for c, mark := range m {
		switch mark {
		case markSpare:
			a.Spare = append(a.Spare, c)
			a.CIDs = append(a.CIDs, c)
		case markHeld:
			a.CIDs = append(a.CIDs, c)
		case markOlder:
			a.Older = append(a.Older, c)
		case markGone:
			a.Gone = append(a.Gone, c)
		}
	}
}

// sum is the same for equal lists, whatever their order.
func (m marks) sum() string {
	var sum uint64
	for c, mark := range m {
		h := fnv.New64a()
		h.Write([]byte{mark})
		h.Write([]byte(c))
		sum ^= h.Sum64()
	}
	return fmt.Sprintf("%016x", sum)
}

// ── The side that is asked ───────────────────────────────────────────────────

// ownList is the list of one VM as this store last told it, and when each block changed.
type ownList struct {
	id    string // a new one each time the history starts again
	state int
	marks marks
	since map[string]int // block → state in which it got its mark
	gone  int
}

func newOwnList() *ownList {
	return &ownList{id: rand.Text(), marks: make(marks), since: make(map[string]int)}
}

// update notes the difference between the last answer and this one.
func (l *ownList) update(now marks) {
	changed := false
	set := func(c string, mark byte) {
		if !changed {
			changed = true
			l.state++
		}
		l.marks[c] = mark
		l.since[c] = l.state
	}
	for c, mark := range l.marks {
		if _, ok := now[c]; !ok && mark != markGone {
			set(c, markGone)
			l.gone++
		}
	}
	for c, mark := range now {
		if old, ok := l.marks[c]; !ok || old != mark {
			if old == markGone {
				l.gone--
			}
			set(c, mark)
		}
	}
}

// changesSince cuts an answer down to what is new to a reader who knows `state` of list `id`.
func (l *ownList) changesSince(id string, state int, a *ownerAnswer) {
	a.List, a.State = l.id, l.state
	if id != l.id || state > l.state {
		return
	}
	news := make(marks)
	for c, at := range l.since {
		if at > state {
			news[c] = l.marks[c]
		}
	}
	a.Changes = true
	news.writeTo(a)
}

// answerChanges completes an answer for a reader who asked for changes.
func (n *BlockNode) answerChanges(query url.Values, a *ownerAnswer) {
	var state int
	fmt.Sscan(query.Get("state"), &state)
	now := marksOf(*a)
	a.Sum = now.sum()

	n.listsMu.Lock()
	defer n.listsMu.Unlock()
	l, ok := n.ownLists[a.VMId]
	if !ok || l.gone > len(l.marks)/2+1000 { // start again rather than remember all that ever was
		l = newOwnList()
		n.ownLists[a.VMId] = l
	}
	l.update(now)
	l.changesSince(query.Get("list"), state, a)
}

// ── The side that asks ───────────────────────────────────────────────────────

// knownList is another store's list of a VM, as this store last read it.
type knownList struct {
	id    string
	state int
	marks marks
	read  time.Time
}

// readList returns another store's list of a VM.
func (n *BlockNode) readList(ctx context.Context, id, vmId string) (a ownerAnswer, err error) {
	key := id + "/" + vmId
	n.listsMu.Lock()
	known, ok := n.knownLists[key]
	n.listsMu.Unlock()
	if !ok {
		known = knownList{id: "none"}
	}
	for {
		query := url.Values{"list": {known.id}, "state": {fmt.Sprint(known.state)}}
		var data []byte
		data, err = n.askStore(ctx, http.MethodGet, id, "/owners/"+url.PathEscape(vmId)+"?"+query.Encode(), nil)
		n.mu.Lock()
		n.diag.ListBytes += int64(len(data))
		n.mu.Unlock()
		if err != nil {
			return
		}
		a = ownerAnswer{}
		if err = json.Unmarshal(data, &a); err != nil || a.List == "" { // an earlier release sends all
			return
		}
		all := marksOf(a)
		if a.Changes {
			news := all
			all = make(marks, len(known.marks)+len(news))
			for c, mark := range known.marks {
				all[c] = mark
			}
			for c, mark := range news {
				all[c] = mark
			}
			for _, c := range a.Gone {
				delete(all, c)
			}
			if all.sum() != a.Sum {
				known = knownList{id: "none"}
				continue // at most once: the whole list comes now
			}
		}
		n.listsMu.Lock()
		n.knownLists[key] = knownList{id: a.List, state: a.State, marks: all, read: time.Now()}
		n.listsMu.Unlock()
		all.writeTo(&a)
		return
	}
}

// forgetLists drops lists that nobody reads any more.
func (n *BlockNode) forgetLists() {
	n.listsMu.Lock()
	defer n.listsMu.Unlock()
	for key, l := range n.knownLists {
		if time.Since(l.read) > 3*SyncInterval {
			delete(n.knownLists, key)
		}
	}
	for vmId := range n.ownLists {
		if _, listed := n.guests.vm(vmId); !listed {
			delete(n.ownLists, vmId)
		}
	}
}

// vmSet collects VMs to look at, each once.
type vmSet struct {
	mu     sync.Mutex
	ids    map[string]struct{}
	signal chan struct{}
}

func newVMSet() *vmSet {
	return &vmSet{ids: make(map[string]struct{}), signal: make(chan struct{}, 1)}
}

func (s *vmSet) add(id string) {
	s.mu.Lock()
	s.ids[id] = struct{}{}
	s.mu.Unlock()
	select {
	case s.signal <- struct{}{}:
	default:
	}
}

func (s *vmSet) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := keys(s.ids)
	clear(s.ids)
	return ids
}
