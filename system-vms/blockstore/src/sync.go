package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

// ═══════════════════════════════════════════════════════════════════
// Getting the blocks this store has to keep
// ═══════════════════════════════════════════════════════════════════
//
// Every SyncInterval, and when a store joins or leaves, each store looks at the block
// lists of the others, fetches what it has to keep and lacks, and deletes what a VM no
// longer needs. A new block is also announced on the new-blocks topic, so it usually
// arrives before the next round. Whatever goes wrong with a block, the next round
// tries it again: there is nothing to retry or repair in between.

// SyncInterval is a variable for the tests only.
var SyncInterval = 5 * time.Minute

const (
	// StallTimeout ends a transfer in which no byte arrives. One that is only slow goes on.
	StallTimeout = 60 * time.Second
	PieceBytes   = 16 * 1024
)

// fetchJob is a block to get. Sources are API addresses, the likeliest first.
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
	signal chan struct{}
}

func newFetchQueue() *fetchQueue {
	return &fetchQueue{known: make(map[string]struct{}), signal: make(chan struct{}, 1)}
}

func (q *fetchQueue) add(j fetchJob) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.known[j.c.KeyString()]; ok {
		return
	}
	q.known[j.c.KeyString()] = struct{}{}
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

func (q *fetchQueue) done(j fetchJob) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.known, j.c.KeyString())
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
			delete(q.known, j.c.KeyString())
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
		n.fetchBlock(ctx, j)
		n.fetches.done(j)
	}
}

func (n *BlockNode) fetchBlock(ctx context.Context, j fetchJob) {
	cidStr := j.c.String()
	if n.keepIfHere(ctx, j.c, j.vmId) || n.isFull() {
		return
	}
	start := time.Now()
	blk, err := n.download(ctx, j)
	if err != nil {
		n.diagLog.Add("fetch_fail", map[string]interface{}{
			"cid": cidShort(cidStr), "error": err.Error(), "duration_ms": time.Since(start).Milliseconds()})
		return
	}
	if err := n.keepBlock(ctx, blk, j.vmId, 0); err != nil {
		log.Printf("store block %s: %v", cidShort(cidStr), err)
		return
	}
	n.mu.Lock()
	n.bitswapReceived++
	n.mu.Unlock()
	n.diagLog.Add("fetch", map[string]interface{}{
		"cid": cidShort(cidStr), "bytes": len(blk.RawData()), "duration_ms": time.Since(start).Milliseconds()})
	n.announceToDHT(j.c)
}

// download gets a block straight from a store that has it. Bitswap finds it when none of
// those answers, but gives up on a slow line: its sender allows a 1 MB block about 86 s.
func (n *BlockNode) download(ctx context.Context, j fetchJob) (blocks.Block, error) {
	for _, src := range j.sources {
		blk, err := httpFetch(ctx, src, j.c, StallTimeout)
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

// peerHTTP talks to other block stores. No overall timeout: see StallTimeout.
var peerHTTP = &http.Client{Transport: &http.Transport{
	DialContext:         (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
	MaxIdleConnsPerHost: GossipSubFetchWorkers,
	IdleConnTimeout:     90 * time.Second,
}}

// askPeer sends a request to another block store and returns the answer. It takes as long
// as it needs, but ends when nothing arrives for `stall`.
func askPeer(ctx context.Context, method, url string, body []byte, stall time.Duration) ([]byte, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	watchdog := time.AfterFunc(stall, cancel)
	defer watchdog.Stop()

	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	resp, err := peerHTTP.Do(req)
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

func getJSON(ctx context.Context, url string, into any) error {
	data, err := askPeer(ctx, http.MethodGet, url, nil, StallTimeout)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, into)
}

// httpFetch downloads a block and checks its content against its id.
func httpFetch(ctx context.Context, apiURL string, c cid.Cid, stall time.Duration) (blocks.Block, error) {
	data, err := askPeer(ctx, http.MethodGet, apiURL+"/blocks/"+c.String()+"?local=1", nil, stall)
	if err != nil {
		return nil, err
	}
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
// ?local=1  only from this store's own disk (another store asks)
// ?owner=   also list the block under that VM (a rebuild on this node asks)
func (n *BlockNode) getBlock(w http.ResponseWriter, r *http.Request, c cid.Cid) {
	ctx := r.Context()
	owner := r.URL.Query().Get("owner")
	blk, err := n.bstore.Get(ctx, c)
	if err != nil && r.URL.Query().Get("local") == "" {
		fetchCtx, cancel := context.WithTimeout(ctx, BitswapTimeout)
		defer cancel()
		if blk, err = n.bsExch.GetBlock(fetchCtx, c); err == nil {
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

// ── new-blocks topic ─────────────────────────────────────────────────────────

func (n *BlockNode) handleNewBlockAnnouncement(ann NewBlockAnnouncement) {
	c, err := cid.Decode(ann.CID)
	if err != nil || ann.VMId == "" {
		return
	}
	stores := n.liveStores()
	keep := isKeeper(n.key, stores, ann.SourcePeerID, c, ann.ReplicationFactor)
	n.mu.Lock()
	if keep {
		n.diag.XORAccepted++
	} else {
		n.diag.XORRejected++
	}
	n.mu.Unlock()
	if !keep {
		return
	}
	job := fetchJob{c: c, vmId: ann.VMId}
	for _, s := range stores {
		if s.id == ann.SourcePeerID && s.apiURL != "" {
			job.sources = []string{s.apiURL}
		}
	}
	n.fetches.add(job)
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
	stores := n.liveStores()
	holders := make(map[string][]store) // VM → stores that know it
	var mu sync.Mutex
	forEach(stores, func(s store) {
		var list struct {
			VMIds []string `json:"vmIds"`
		}
		if s.apiURL == "" || getJSON(ctx, s.apiURL+"/owners", &list) != nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		for _, id := range list.VMIds {
			holders[id] = append(holders[id], s)
		}
	})

	queued := 0
	for vmId, known := range holders {
		if ctx.Err() != nil {
			return
		}
		answers := make(map[string]ownerAnswer, len(known))
		forEach(known, func(s store) {
			var a ownerAnswer
			if getJSON(ctx, s.apiURL+"/owners/"+url.PathEscape(vmId), &a) == nil {
				mu.Lock()
				answers[s.id] = a
				mu.Unlock()
			}
		})
		queued += n.syncVM(ctx, vmId, stores, answers)
	}
	if len(holders) > 0 {
		n.diagLog.Add("sync", map[string]interface{}{"stores": len(stores), "vms": len(holders), "queued": queued})
	}
}

// syncVM compares one VM's lists with what is here. Returns the number of blocks to fetch.
func (n *BlockNode) syncVM(ctx context.Context, vmId string, stores []store, answers map[string]ownerAnswer) int {
	meta, _ := n.loadOwnerMeta(vmId)
	hostID := ""
	for id, a := range answers {
		if a.Hosting && (hostID == "" || a.Version > answers[hostID].Version) {
			hostID = id
		}
	}
	if mine, here := n.hostedAnswer(vmId); here {
		if hostID == "" || answers[hostID].Version <= mine.Version {
			return 0 // the VM runs on this node
		}
		n.forgetHosted(vmId) // it moved away
	}

	// The VM's own node knows what is current. An answer older than what this store
	// has seen comes from a node the VM has left.
	host := answers[hostID]
	upToDate := hostID != "" && host.Version >= meta.ManifestVersion
	want := make(map[string]struct{})
	if upToDate {
		meta = ownerMetadata{ReplicationFactor: host.ReplicationFactor, ManifestVersion: host.Version, HostPeerID: hostID}
		n.saveOwnerMeta(vmId, meta)
		for _, c := range host.CIDs {
			want[c] = struct{}{}
		}
		n.fetches.keepOnly(vmId, want)
		if host.Complete {
			n.deleteMu.Lock()
			n.dropOutdated(ctx, vmId, host.CIDs, host.Older)
			n.deleteMu.Unlock()
		}
	} else {
		// It is away, or runs an earlier release. The others still make up for a
		// store that was lost.
		for id, a := range answers {
			if meta.HostPeerID == "" {
				meta.HostPeerID = a.HostPeerID
			}
			if meta.HostPeerID == "" && len(answers) == 1 {
				meta.HostPeerID = id // nobody else has the VM's blocks
			}
			meta.ReplicationFactor = max(meta.ReplicationFactor, a.ReplicationFactor)
			for _, c := range a.CIDs {
				want[c] = struct{}{}
			}
		}
	}
	if meta.HostPeerID == n.host.ID().String() {
		return 0 // the VM runs on this node, with a node agent of an earlier release
	}
	copies := max(meta.ReplicationFactor, 1)

	holding := make(map[string][]string) // block → API addresses of the stores that have it
	copied := make(map[string]int)       // block → copies outside the VM's own node
	for _, s := range stores {
		a, ok := answers[s.id]
		if !ok {
			continue
		}
		for _, c := range a.CIDs {
			if s.id == meta.HostPeerID { // most likely to have it, so first
				holding[c] = append([]string{s.apiURL}, holding[c]...)
				continue
			}
			holding[c] = append(holding[c], s.apiURL)
			copied[c]++
		}
	}

	queued := 0
	for cidStr := range want {
		c, err := cid.Decode(cidStr)
		if err != nil {
			continue
		}
		if n.keepIfHere(ctx, c, vmId) {
			continue
		}
		if copied[cidStr] >= copies || n.isFull() || !isKeeper(n.key, stores, meta.HostPeerID, c, copies) {
			continue
		}
		n.fetches.add(fetchJob{c: c, vmId: vmId, sources: holding[cidStr]})
		queued++
	}
	return queued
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
