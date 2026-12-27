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
// order gets them. It then also deletes blocks of its own node's VMs that enough other
// stores really hold: that copy is not one of those that count.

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

// runGC deletes blocks of VMs on this node that enough other stores hold, longest unused
// first. What it keeps for other nodes is handled by dropSpare.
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
	keepers := make(map[string][]store) // VM on this node → stores that keep its copies
	copiesOf := make(map[string]int)
	for _, vm := range n.guests.allVMs() {
		if vm.Host == n.self().id {
			order := n.guests.order(vm, stores)
			copiesOf[vm.VMID] = vm.copiesIn(order)
			keepers[vm.VMID] = front(order, copiesOf[vm.VMID])
		}
	}

	// What each of them would have to hold.
	ask := make(map[string][]string)
	for _, b := range all {
		for _, vmId := range owners[b.cid] {
			for _, s := range keepers[vmId] {
				ask[s.id] = append(ask[s.id], b.cid)
			}
		}
	}
	holds := make(map[string]map[string]struct{})
	for _, s := range stores {
		holds[s.id] = make(map[string]struct{})
		for cids := ask[s.id]; len(cids) > 0; {
			k := min(len(cids), 1000) // small enough for the read timeout of a slow store
			body, _ := json.Marshal(map[string]any{"cids": cids[:k]})
			cids = cids[k:]
			var answer struct {
				Present []string `json:"present"`
			}
			data, err := n.askStore(ctx, http.MethodPost, s.id, "/blocks/has", body)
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
		spare := len(owners[b.cid]) > 0 // or nobody can say whether it is needed
		for _, vmId := range owners[b.cid] {
			copies := 0
			for _, s := range keepers[vmId] {
				if _, ok := holds[s.id][b.cid]; ok {
					copies++
				}
			}
			spare = spare && copiesOf[vmId] > 0 && copies >= copiesOf[vmId]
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
