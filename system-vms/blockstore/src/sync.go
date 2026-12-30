package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/ipfs/boxo/blockstore"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

// ═══════════════════════════════════════════════════════════════════
// Getting the blocks this store has to keep
// ═══════════════════════════════════════════════════════════════════
//
// Every SyncInterval, and when a store joins or leaves, each store looks at the VMs it
// has to keep: it reads the block lists of the VM's own store and of the others that keep
// it, fetches what it lacks, and deletes what a VM no longer needs or others keep instead.
// The store of a VM's own node also tells the ones that keep it about a new version, so it
// usually arrives before the next round. Whatever goes wrong with a block, the next round
// tries it again: there is nothing to retry or repair in between.

// SyncInterval is a variable for the tests only.
var SyncInterval = 5 * time.Minute

const (
	// StallTimeout ends a transfer in which no byte arrives. One that is only slow goes on.
	StallTimeout = 60 * time.Second
	PieceBytes   = 16 * 1024
)

// fetchJob is a block to get. Sources are peer ids of stores, the likeliest first.
type fetchJob struct {
	c       cid.Cid
	vmId    string
	sources []string
}

// fetchQueue holds each block once, in the order in which they were asked for.
type fetchQueue struct {
	mu     sync.Mutex
	jobs   []fetchJob
	known  map[string]struct{} // waiting or being fetched
	open   map[string]int      // VM → how many of its blocks are
	signal chan struct{}
}

func newFetchQueue() *fetchQueue {
	return &fetchQueue{known: make(map[string]struct{}), open: make(map[string]int), signal: make(chan struct{}, 1)}
}

func (q *fetchQueue) add(j fetchJob) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.known[j.c.KeyString()]; ok {
		return
	}
	q.known[j.c.KeyString()] = struct{}{}
	q.open[j.vmId]++
	q.jobs = append(q.jobs, j)
	q.wake()
}

func (q *fetchQueue) wake() {
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

func (q *fetchQueue) next(ctx context.Context) (fetchJob, bool) {
	for {
		q.mu.Lock()
		if len(q.jobs) > 0 {
			j := q.jobs[0]
			q.jobs = q.jobs[1:]
			if len(q.jobs) > 0 {
				q.wake() // for the next worker
			}
			q.mu.Unlock()
			return j, true
		}
		q.mu.Unlock()
		select {
		case <-q.signal:
		case <-ctx.Done():
			return fetchJob{}, false
		}
	}
}

// done says whether that was the last block of its VM.
func (q *fetchQueue) done(j fetchJob) (last bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.drop(j)
}

func (q *fetchQueue) drop(j fetchJob) (last bool) {
	delete(q.known, j.c.KeyString())
	if q.open[j.vmId]--; q.open[j.vmId] > 0 {
		return false
	}
	delete(q.open, j.vmId)
	return true
}

// keepOnly drops waiting blocks of a VM that are no longer wanted.
func (q *fetchQueue) keepOnly(vmId string, wanted map[string]struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	kept := q.jobs[:0]
	for _, j := range q.jobs {
		if _, ok := wanted[j.c.String()]; ok || j.vmId != vmId {
			kept = append(kept, j)
		} else {
			q.drop(j)
		}
	}
	clear(q.jobs[len(kept):])
	q.jobs = kept
}

func (n *BlockNode) runFetchWorker(ctx context.Context) {
	for {
		j, ok := n.fetches.next(ctx)
		if !ok {
			return
		}
		here := n.fetchBlock(ctx, j)
		if vm, ok := n.guests.vm(j.vmId); !n.fetches.done(j) || !ok {
			continue
		} else if !vm.isSnapshot() {
			n.sendNews(ctx, vm.VMID, []store{{id: vm.Host}}) // it can count now
		} else if here {
			n.toLookAt.add(vm.VMID) // for what the lists name, or to say that all is here
		}
	}
}

func (n *BlockNode) fetchBlock(ctx context.Context, j fetchJob) (here bool) {
	cidStr := j.c.String()
	if n.keepIfHere(ctx, j.c, j.vmId) {
		return true
	}
	if n.isFull() {
		return false
	}
	start := time.Now()
	blk, err := n.download(ctx, j)
	if err != nil {
		n.diagLog.Add("fetch_fail", map[string]interface{}{
			"cid": cidShort(cidStr), "error": err.Error(), "duration_ms": time.Since(start).Milliseconds()})
		return false
	}
	if err := n.keepBlock(ctx, blk, j.vmId, 0); err != nil {
		log.Printf("store block %s: %v", cidShort(cidStr), err)
		return false
	}
	n.mu.Lock()
	n.bitswapReceived++
	n.mu.Unlock()
	n.diagLog.Add("fetch", map[string]interface{}{
		"cid": cidShort(cidStr), "bytes": len(blk.RawData()), "duration_ms": time.Since(start).Milliseconds()})
	n.announceToDHT(j.c)
	return true
}

// download gets a block straight from a store that has it. Bitswap finds it when none of
// those answers, but gives up on a slow line: its sender allows a 1 MB block about 86 s.
func (n *BlockNode) download(ctx context.Context, j fetchJob) (blocks.Block, error) {
	for _, src := range j.sources {
		blk, err := n.fetchFrom(ctx, src, j.c)
		if err == nil {
			return blk, nil
		}
		n.diagLog.Add("fetch_source_fail", map[string]interface{}{
			"cid": cidShort(j.c.String()), "source": src, "error": err.Error()})
	}
	ctx, cancel := context.WithTimeout(ctx, BitswapTimeout)
	defer cancel()
	return n.bsExch.NewSession(ctx).GetBlock(ctx, j.c)
}

// askPeer sends a request to another block store and returns the answer. It takes as long
// as it needs, but ends when nothing arrives for `stall`.
func askPeer(ctx context.Context, client *http.Client, method, url string, body []byte, stall time.Duration) ([]byte, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	watchdog := time.AfterFunc(stall, cancel)
	defer watchdog.Stop()

	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var data bytes.Buffer
	for data.Len() <= MaxBlockBytes {
		k, err := io.CopyN(&data, resp.Body, PieceBytes)
		if k > 0 {
			watchdog.Reset(stall)
		}
		if err == io.EOF {
			return data.Bytes(), nil
		}
		if err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("answer is larger than %d bytes", MaxBlockBytes)
}

// writeSlowly is the other end of askPeer. The server's write timeout covers a whole
// answer, so every piece gets its own.
func writeSlowly(w http.ResponseWriter, data []byte) {
	out := http.NewResponseController(w)
	for len(data) > 0 {
		k := min(len(data), PieceBytes)
		_ = out.SetWriteDeadline(time.Now().Add(StallTimeout))
		if _, err := w.Write(data[:k]); err != nil {
			return
		}
		data = data[k:]
	}
}

func (n *BlockNode) askStore(ctx context.Context, method, id, path string, body []byte) ([]byte, error) {
	return askPeer(ctx, n.storeHTTP, method, "http://"+id+path, body, StallTimeout)
}

// fetchFrom downloads a block from a store and checks its content against its id.
func (n *BlockNode) fetchFrom(ctx context.Context, id string, c cid.Cid) (blocks.Block, error) {
	data, err := n.askStore(ctx, http.MethodGet, id, "/blocks/"+c.String(), nil)
	if err != nil {
		return nil, err
	}
	return checkedBlock(data, c)
}

func checkedBlock(data []byte, c cid.Cid) (blocks.Block, error) {
	got, err := c.Prefix().Sum(data)
	if err != nil {
		return nil, err
	}
	if !got.Equals(c) {
		return nil, fmt.Errorf("content does not match its id")
	}
	return blocks.NewBlockWithCid(data, c)
}

// ── GET /blocks/{cid} ────────────────────────────────────────────────────────
// local  only from this store's own disk (another store asks)
// owner  also list the block under that VM (a rebuild on this node asks)
func (n *BlockNode) getBlock(w http.ResponseWriter, r *http.Request, c cid.Cid, owner string, local bool) {
	ctx := r.Context()
	blk, err := n.bstore.Get(ctx, c)
	if errors.Is(err, blockstore.ErrHashMismatch) {
		n.dropDamaged(ctx, c)
	}
	if err != nil && !local {
		if blk, err = n.download(ctx, fetchJob{c: c, vmId: owner, sources: n.keepersOf(owner)}); err == nil {
			if err := n.keepBlock(ctx, blk, owner, 0); err != nil {
				log.Printf("store block %s: %v", cidShort(c.String()), err)
			}
			n.mu.Lock()
			n.bitswapReceived++
			n.mu.Unlock()
		}
	}
	if err != nil {
		http.Error(w, "block not found", http.StatusNotFound)
		return
	}
	if n.keepIfHere(ctx, c, owner) {
		n.touchBlock(c.String(), int64(len(blk.RawData())))
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", fmt.Sprint(len(blk.RawData())))
	w.Header().Set("X-Block-CID", c.String())
	writeSlowly(w, blk.RawData())
}

// keepersOf returns the live stores that should have a VM's blocks: the one on its own node
// and those that keep its copies.
func (n *BlockNode) keepersOf(vmId string) (ids []string) {
	vm, ok := n.guests.vm(vmId)
	if !ok {
		return nil
	}
	stores := n.liveStores()
	if slices.ContainsFunc(stores, func(s store) bool { return s.id == vm.Host }) {
		ids = append(ids, vm.Host)
	}
	order := n.guests.order(vm, stores)
	for _, s := range front(order, vm.copiesIn(order)) {
		ids = append(ids, s.id)
	}
	return ids
}

// ── Sync ─────────────────────────────────────────────────────────────────────

func (n *BlockNode) requestSync() {
	select {
	case n.syncRequests <- struct{}{}:
	default: // one is due already
	}
}

func (n *BlockNode) runSync(ctx context.Context) {
	ticker := time.NewTicker(SyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-n.toLookAt.signal:
			stores := append(n.liveStores(), n.self())
			for _, id := range n.toLookAt.take() {
				vm, ok := n.guests.vm(id)
				mine := false
				if ok {
					_, mine = n.lookAt(ctx, vm, stores)
				}
				if !mine && vm.Host != n.self().id { // others think it is, so its list may be old
					n.guests.ask()
				}
			}
			continue
		case <-ticker.C:
		case <-n.syncRequests:
		}
		n.syncAll(ctx)
		if n.isFull() {
			n.runGC(ctx)
		}
	}
}

func (n *BlockNode) syncAll(ctx context.Context) {
	stores := append(n.liveStores(), n.self())
	vms, queued := 0, 0
	for _, vm := range n.guests.allVMs() {
		if ctx.Err() != nil {
			return
		}
		if k, mine := n.lookAt(ctx, vm, stores); mine {
			vms++
			queued += k
		}
	}
	n.forgetLists()
	if vms > 0 {
		n.diagLog.Add("sync", map[string]interface{}{"stores": len(stores) - 1, "vms": vms, "queued": queued})
	}
}

// lookAt does this store's part for a VM: count its copies, or keep one.
func (n *BlockNode) lookAt(ctx context.Context, vm guestVM, stores []store) (queued int, mine bool) {
	if vm.isSnapshot() {
		return n.syncSnapshot(ctx, vm, stores)
	}
	if vm.Host == n.self().id {
		n.countCopies(ctx, vm, stores)
		return 0, false
	}
	return n.syncVM(ctx, vm, stores)
}

// readLists asks stores for their lists of a VM. Those that don't answer, or have nothing
// for it, are missing in the result.
func (n *BlockNode) readLists(ctx context.Context, vmId string, from []store) map[string]ownerAnswer {
	answers := make(map[string]ownerAnswer)
	var mu sync.Mutex
	forEach(from, func(s store) {
		if s.id == n.self().id {
			return
		}
		if a, err := n.readList(ctx, s.id, vmId); err == nil {
			mu.Lock()
			answers[s.id] = a
			mu.Unlock()
		}
	})
	return answers
}

// syncVM compares one VM's lists with what is here. Returns the number of blocks to fetch,
// and whether this store has anything to do with the VM.
func (n *BlockNode) syncVM(ctx context.Context, vm guestVM, stores []store) (queued int, mine bool) {
	me := n.self().id
	if !n.guests.knowsStore(me) {
		return 0, false
	}
	order := n.guests.order(vm, stores)
	copies := vm.copiesIn(order)
	keepers := front(order, copies)
	hosted, wasHere := n.hostedAnswer(vm.VMID)
	if !wasHere && !slices.ContainsFunc(keepers, func(s store) bool { return s.id == me }) && len(n.owners.list(vm.VMID)) == 0 {
		return 0, false
	}

	answers := n.readLists(ctx, vm.VMID, append(slices.DeleteFunc(slices.Clone(stores), func(s store) bool { return s.id != vm.Host }), keepers...))
	host, hostUp := answers[vm.Host]
	if !hostUp { // others may still have what the keepers lack
		maps.Copy(answers, n.readLists(ctx, vm.VMID, order[len(keepers):]))
	}
	if wasHere {
		if !host.Hosting || host.Version <= hosted.Version {
			return 0, true // it is on its way to another node, which hasn't taken over yet
		}
		n.forgetHosted(vm.VMID)
	}

	// The VM's own node knows what is current. If its answer is older than what this store
	// has seen, the VM came back to a node it had left before.
	meta, _ := n.loadOwnerMeta(vm.VMID)
	upToDate := host.Hosting && host.Version >= meta.ManifestVersion
	want := make(map[string]struct{})
	if upToDate {
		meta.ReplicationFactor, meta.ManifestVersion = vm.Copies, host.Version
		n.takeConfirmation(vm, host.Confirmation, &meta)
		err := n.saveOwnerMeta(vm.VMID, meta)
		if err != nil {
			log.Printf("owner meta: VM %s: %v", vm.VMID, err)
		}
		for _, c := range host.CIDs {
			want[c] = struct{}{}
		}
		if host.Complete && err == nil { // not before the confirmation of what stays is safe
			n.deleteMu.Lock()
			n.dropOutdated(ctx, vm.VMID, host.CIDs, host.Older)
			n.deleteMu.Unlock()
		}
	} else { // the others still make up for a store that was lost
		for _, a := range answers {
			for _, c := range a.CIDs {
				want[c] = struct{}{}
			}
		}
	}

	sources := sourcesOf(answers, order)
	if hostUp { // it may lack a block, but is the likeliest to have it
		for _, c := range host.CIDs {
			sources[c] = append([]string{vm.Host}, slices.DeleteFunc(sources[c], func(id string) bool { return id == vm.Host })...)
		}
	}
	// Where the location rules allow fewer stores than copies, these are all there can be.
	queued = n.share(ctx, vm, order, copies, min(copies, len(order)), want, answers, sources, upToDate)
	if upToDate && queued == 0 && host.Confirmation.read().Version < host.Version {
		n.sendNews(ctx, vm.VMID, []store{{id: vm.Host}}) // it can count now
	}
	return queued, true
}

// share fetches those of the wanted blocks that this store has to keep, and deletes what enough
// others keep instead. all: nothing else is wanted. Returns the number of blocks to fetch.
func (n *BlockNode) share(ctx context.Context, vm guestVM, order []store, copies, enough int, want map[string]struct{},
	answers map[string]ownerAnswer, sources map[string][]string, all bool) int {
	me := n.self().id
	keeps := make(map[string]map[string]struct{}) // store → blocks it has and won't delete
	kept := make(map[string]int)                  // block → stores that keep it
	for _, s := range order {
		a, ok := answers[s.id]
		if !ok || a.Hosting { // that would be the list of a VM that has left it
			continue
		}
		keeps[s.id] = make(map[string]struct{}, len(a.CIDs))
		for _, c := range a.CIDs {
			keeps[s.id][c] = struct{}{}
		}
		for _, c := range a.Spare {
			delete(keeps[s.id], c)
		}
		for c := range keeps[s.id] {
			kept[c]++
		}
	}
	isNeeded := func(cidStr string) bool {
		return needed(order, me, copies, func(id string) bool { _, ok := keeps[id][cidStr]; return ok })
	}

	missing := make(map[string]struct{})
	var jobs []fetchJob
	for cidStr := range want {
		c, err := cid.Decode(cidStr)
		if err != nil || !isNeeded(cidStr) || n.keepIfHere(ctx, c, vm.VMID) || n.isFull() {
			continue
		}
		missing[cidStr] = struct{}{}
		jobs = append(jobs, fetchJob{c: c, vmId: vm.VMID, sources: sources[cidStr]})
	}
	if all {
		n.fetches.keepOnly(vm.VMID, missing)
	}
	for _, j := range jobs {
		n.fetches.add(j)
	}
	n.dropSpare(ctx, vm.VMID, enough, isNeeded, kept)
	return len(jobs)
}

// forEach runs f for every store, a few at a time, and waits for all.
func forEach(stores []store, f func(store)) {
	slots := make(chan struct{}, 16)
	var wg sync.WaitGroup
	for _, s := range stores {
		wg.Add(1)
		slots <- struct{}{}
		go func(s store) {
			defer func() { <-slots; wg.Done() }()
			f(s)
		}(s)
	}
	wg.Wait()
}
