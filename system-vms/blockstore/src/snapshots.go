package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/ipfs/go-cid"
)

// ═══════════════════════════════════════════════════════════════════
// Snapshots
// ═══════════════════════════════════════════════════════════════════
//
// A snapshot is a VM's disk as it was once, kept until the customer deletes it. For the
// stores it owns blocks like a VM does, under an id of its own, so blocks that it shares
// with the VM and its other snapshots are stored once. It never changes, and it doesn't need
// the VM: the guest list names its block lists, those name all its blocks, and every store
// that has the lists can say by itself whether its copy is complete.
//
// The node agent first gives the blocks to the store on its own node (claimSnapshot). Then
// the orchestrator puts the snapshot on the guest list, and the stores that are to keep it
// get it from there.

// isSnapshot: anything else on the guest list is a VM.
func (vm guestVM) isSnapshot() bool { return vm.Of != "" }

// claimSnapshot: POST /snapshots/{id}, for the node agent. It says which blocks a snapshot
// consists of, and learns which of them this store doesn't have. Once it has all, the
// answer names the lists.
func (n *BlockNode) claimSnapshot(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var claim struct {
		ChunkMap    map[int64]string `json:"chunkMap"`
		BlockSizeKB int              `json:"blockSizeKb"`
	}
	if err := json.NewDecoder(r.Body).Decode(&claim); err != nil || len(claim.ChunkMap) == 0 || claim.BlockSizeKB <= 0 {
		http.Error(w, "chunkMap and blockSizeKb required", http.StatusBadRequest)
		return
	}
	var answer struct {
		Missing []string `json:"missing"`
		Lists   []string `json:"lists"`
	}
	names := make(map[string]struct{})
	for _, name := range claim.ChunkMap {
		names[name] = struct{}{}
	}
	var err error
	if answer.Missing, err = n.keepThoseHere(r.Context(), id, keys(names)); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if len(answer.Missing) == 0 {
		lists, err := blockLists(claim.ChunkMap, int64(claim.BlockSizeKB)*1024)
		for _, list := range lists {
			if err == nil {
				err = n.keepBlock(r.Context(), list, id, 0)
			}
			answer.Lists = append(answer.Lists, list.Cid().String())
		}
		if err != nil {
			http.Error(w, fmt.Sprintf("store the block lists: %v", err), http.StatusInternalServerError)
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(answer)
}

// keepThoseHere lists blocks under an owner and returns those that aren't here.
func (n *BlockNode) keepThoseHere(ctx context.Context, owner string, names []string) (missing []string, err error) {
	n.deleteMu.RLock()
	defer n.deleteMu.RUnlock()
	var here []string
	for _, name := range names {
		c, err := cid.Decode(name)
		if err != nil {
			return nil, fmt.Errorf("invalid CID %q", name)
		}
		if has, _ := n.bstore.Has(ctx, c); has {
			here = append(here, name)
		} else {
			missing = append(missing, name)
		}
	}
	return missing, n.owners.add(owner, here...)
}

// snapshotBlocks returns the blocks of a snapshot, its lists among them. complete: not only
// those of the lists that are here.
func (n *BlockNode) snapshotBlocks(ctx context.Context, lists []string) (names map[string]struct{}, complete bool) {
	names, complete = make(map[string]struct{}), true
	for _, list := range lists {
		names[list] = struct{}{}
		c, err := cid.Decode(list)
		if err != nil {
			return names, false
		}
		blk, err := n.bstore.Get(ctx, c)
		if err != nil {
			complete = false
			continue
		}
		for _, line := range bytes.Split(bytes.TrimSpace(blk.RawData()), []byte("\n")) {
			if _, name, ok := bytes.Cut(line, []byte(" ")); ok {
				names[string(name)] = struct{}{}
			}
		}
	}
	return
}

// syncSnapshot is syncVM for a snapshot.
func (n *BlockNode) syncSnapshot(ctx context.Context, snap guestVM, stores []store) (queued int, mine bool) {
	me := n.self().id
	if !n.guests.knowsStore(me) {
		return 0, false
	}
	order := n.guests.order(snap, stores)
	keepers := front(order, snap.Copies)
	keep := slices.ContainsFunc(keepers, func(s store) bool { return s.id == me })
	if !keep && len(n.owners.list(snap.VMID)) == 0 {
		return 0, false
	}

	want, complete := n.snapshotBlocks(ctx, snap.Lists)
	host := slices.DeleteFunc(slices.Clone(stores), func(s store) bool { return s.id != snap.Host || slices.Contains(keepers, s) })
	answers := n.readLists(ctx, snap.VMID, append(host, keepers...))
	sources := sourcesOf(answers, order)
	if keep && n.anyWithoutSource(want, sources) {
		maps.Copy(answers, n.readLists(ctx, snap.VMID, slices.DeleteFunc(slices.Clone(stores), func(s store) bool {
			_, asked := answers[s.id]
			return asked
		})))
		sources = sourcesOf(answers, order)
	}

	// The last copy stays, even if the location rules allow it nowhere any more.
	enough := max(1, min(snap.Copies, len(order)))
	queued = n.share(ctx, snap, order, snap.Copies, enough, want, answers, sources, true)
	n.noteWhole(snap, keep && complete && n.hasAll(snap.VMID, want))

	if snap.Host == me { // a new snapshot, which the others haven't heard of
		n.sendNews(ctx, snap.VMID, slices.DeleteFunc(slices.Clone(keepers), func(s store) bool {
			_, knows := answers[s.id]
			return knows || s.id == me
		}))
	}
	return queued, true
}

// sourcesOf returns block → the stores that have it. A store that speaks for the VM lists what
// there is, not what it has.
func sourcesOf(answers map[string]ownerAnswer, order []store) map[string][]string {
	first := make([]string, 0, len(answers))
	for _, s := range order {
		if a, ok := answers[s.id]; ok && !a.Hosting {
			first = append(first, s.id)
		}
	}
	for id, a := range answers {
		if !a.Hosting && !slices.Contains(first, id) {
			first = append(first, id)
		}
	}
	sources := make(map[string][]string)
	for _, id := range first {
		for _, c := range answers[id].CIDs {
			sources[c] = append(sources[c], id)
		}
	}
	return sources
}

func (n *BlockNode) anyWithoutSource(want map[string]struct{}, sources map[string][]string) bool {
	for name := range want {
		if len(sources[name]) > 0 {
			continue
		}
		if c, err := cid.Decode(name); err == nil {
			if has, _ := n.bstore.Has(context.Background(), c); !has {
				return true
			}
		}
	}
	return false
}

func (n *BlockNode) hasAll(owner string, want map[string]struct{}) bool {
	held := make(map[string]struct{})
	for _, c := range n.owners.list(owner) {
		held[c] = struct{}{}
	}
	for c := range want {
		if _, ok := held[c]; !ok {
			return false
		}
	}
	return len(want) > 0
}

// noteWhole signs that this store has a whole copy of a snapshot, or takes that back. It goes
// to the orchestrator with the confirmations of the VMs' copies. Here every store speaks for
// itself, because a snapshot has no store of its own.
func (n *BlockNode) noteWhole(snap guestVM, whole bool) {
	meta, _ := n.loadOwnerMeta(snap.VMID)
	if whole == (meta.Confirmation != nil) {
		return
	}
	meta.Confirmation = nil
	if whole {
		me := n.self().id
		blocks := len(n.owners.list(snap.VMID))
		signed, err := n.sign(confirmation{VMID: snap.VMID, Version: 1, Copies: 1, Blocks: blocks - len(snap.Lists), Lists: snap.Lists,
			BlockSizeKB: BlockSizeBytes / 1024, Holders: map[string]int{me: blocks}, Host: me, CountedAt: time.Now().UTC()})
		if err != nil {
			log.Printf("snapshot %s: %v", snap.VMID, err)
			return
		}
		meta.Confirmation = signed
		log.Printf("snapshot %s of VM %s: whole copy here, %d blocks", snap.VMID, snap.Of, blocks)
	}
	if err := n.saveOwnerMeta(snap.VMID, meta); err != nil {
		log.Printf("snapshot %s: %v", snap.VMID, err)
	}
}
