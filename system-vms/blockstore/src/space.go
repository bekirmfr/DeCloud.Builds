package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sort"
	"syscall"
	"time"

	"github.com/ipfs/go-cid"
)

// ═══════════════════════════════════════════════════════════════════
// Space
// ═══════════════════════════════════════════════════════════════════
//
// Outdated blocks are deleted as soon as they are outdated (dropOutdated). Above
// FullPercent a store takes no more blocks of other nodes' VMs; the next store in the
// order gets them. It then frees space by deleting blocks that enough other stores
// really hold, and never the copy that others rely on.

const (
	FullPercent = 85
	// FreeToPercent: how far cleanup goes, so that it doesn't run again at once.
	FreeToPercent = 80
)

// usableBytes: the share the node offers, but not more than the disk can hold.
func usableBytes(quota int64, dir string) int64 {
	var fs syscall.Statfs_t
	if err := syscall.Statfs(dir, &fs); err != nil {
		return quota
	}
	// A tenth stays free for the operating system, which is on the same disk.
	disk := int64(fs.Blocks) * int64(fs.Bsize) / 10 * 9
	if quota <= 0 || disk < quota {
		return disk
	}
	return quota
}

func (n *BlockNode) touchBlock(cidStr string, size int64) {
	n.accessMu.Lock()
	defer n.accessMu.Unlock()
	n.used += size - n.blockSizes[cidStr]
	n.accessTimes[cidStr] = time.Now()
	n.blockSizes[cidStr] = size
}

func (n *BlockNode) forgetBlock(cidStr string) {
	n.accessMu.Lock()
	defer n.accessMu.Unlock()
	n.used -= n.blockSizes[cidStr]
	delete(n.accessTimes, cidStr)
	delete(n.blockSizes, cidStr)
}

func (n *BlockNode) usedBytes() int64 {
	n.accessMu.Lock()
	defer n.accessMu.Unlock()
	return n.used
}

func (n *BlockNode) usedPercent() float64 {
	return float64(n.usedBytes()) / float64(n.cfg.StorageBytes) * 100
}

func (n *BlockNode) isFull() bool { return n.usedPercent() >= FullPercent }

// loadBlockSizes measures the blocks that are already on disk.
func (n *BlockNode) loadBlockSizes(ctx context.Context) error {
	ch, err := n.bstore.AllKeysChan(ctx)
	if err != nil {
		return err
	}
	for c := range ch {
		// The disk gives only the hash of a block. All ids here are CIDv1 raw.
		c = cid.NewCidV1(cid.Raw, c.Hash())
		size, err := n.bstore.GetSize(ctx, c)
		if err != nil {
			return err
		}
		n.touchBlock(c.String(), int64(size))
	}
	return nil
}

// runGC deletes blocks that enough stores ahead of this one hold, longest unused first.
// Only stores ahead count: two stores can then never delete a block because of each other.
func (n *BlockNode) runGC(ctx context.Context) (freed int64) {
	type block struct {
		cid  string
		used time.Time
		size int64
	}
	n.accessMu.Lock()
	all := make([]block, 0, len(n.accessTimes))
	for c, t := range n.accessTimes {
		all = append(all, block{c, t, n.blockSizes[c]})
	}
	n.accessMu.Unlock()
	sort.Slice(all, func(i, j int) bool { return all[i].used.Before(all[j].used) })

	stores := n.liveStores()
	owners := n.owners.owners()
	metas := make(map[string]ownerMetadata)
	me := n.host.ID().String()

	// What each of them would have to hold.
	ask := make(map[string][]string)
	ahead := make(map[string]map[string][]store) // block → VM → stores that may stand in
	for _, b := range all {
		c, err := cid.Decode(b.cid)
		if err != nil || len(owners[b.cid]) == 0 {
			continue // nobody can say whether it is needed
		}
		ahead[b.cid] = make(map[string][]store)
		for _, vmId := range owners[b.cid] {
			meta, ok := metas[vmId]
			if !ok {
				meta, _ = n.loadOwnerMeta(vmId)
				metas[vmId] = meta
			}
			var list []store
			if meta.HostPeerID == "" {
				// Unknown which copy is on the VM's own node and doesn't count: keep it.
			} else if meta.HostPeerID == me {
				for _, s := range stores { // this copy is not one of those that count
					list = append(list, s)
				}
			} else {
				list = storesAhead(n.key, stores, meta.HostPeerID, c)
			}
			ahead[b.cid][vmId] = list
			for _, s := range list {
				ask[s.id] = append(ask[s.id], b.cid)
			}
		}
	}
	holds := make(map[string]map[string]struct{})
	for _, s := range stores {
		holds[s.id] = make(map[string]struct{})
		for cids := ask[s.id]; s.apiURL != "" && len(cids) > 0; {
			k := min(len(cids), 1000) // small enough for the read timeout of a slow store
			body, _ := json.Marshal(map[string]any{"cids": cids[:k]})
			cids = cids[k:]
			var answer struct {
				Present []string `json:"present"`
			}
			data, err := askPeer(ctx, http.MethodPost, s.apiURL+"/blocks/has", body, StallTimeout)
			if err != nil || json.Unmarshal(data, &answer) != nil {
				break
			}
			for _, c := range answer.Present {
				holds[s.id][c] = struct{}{}
			}
		}
	}

	var deleted int64
	for _, b := range all {
		if n.usedPercent() < FreeToPercent {
			break
		}
		spare := len(ahead[b.cid]) > 0
		for vmId, list := range ahead[b.cid] {
			copies := 0
			for _, s := range list {
				if _, ok := holds[s.id][b.cid]; ok {
					copies++
				}
			}
			spare = spare && copies >= max(metas[vmId].ReplicationFactor, 1)
		}
		if !spare {
			continue
		}
		n.deleteMu.Lock()
		var unused []string
		for _, vmId := range owners[b.cid] {
			unused = n.owners.remove(vmId, []string{b.cid})
		}
		if n.deleteBlocks(ctx, unused) == 1 {
			freed += b.size
			deleted++
		}
		n.deleteMu.Unlock()
	}
	n.mu.Lock()
	n.diag.GCRunCount++
	n.diag.GCBlocksEvicted += deleted
	n.diag.GCBytesFreed += freed
	n.mu.Unlock()
	log.Printf("Cleanup: %d blocks (%d bytes) deleted, now %.1f%% used", deleted, freed, n.usedPercent())
	n.diagLog.Add("gc_run", map[string]interface{}{"blocks_evicted": deleted, "bytes_freed": freed})
	return freed
}

// ── POST /confirmed/{vmId} ───────────────────────────────────────────────────
// Earlier releases deleted the blocks listed here first. Cleanup now asks the stores
// themselves; node agents still send the list, so it is accepted and ignored.
func (n *BlockNode) handleConfirmed(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusNoContent)
}
