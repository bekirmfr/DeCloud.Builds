package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ipfs/boxo/blockstore"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
)

// ═══════════════════════════════════════════════════════════════════
// Which blocks belong to which VM
// ═══════════════════════════════════════════════════════════════════

// ownerIndex lists, per VM, the blocks this store keeps for it. One text file per
// VM (owners/{vmId}.cids), read at startup and mirrored in memory.
type ownerIndex struct {
	mu   sync.Mutex
	dir  string
	byVM map[string]map[string]struct{}
}

func loadOwnerIndex(dir string) *ownerIndex {
	o := &ownerIndex{dir: dir, byVM: make(map[string]map[string]struct{})}
	files, _ := filepath.Glob(filepath.Join(dir, "*.cids"))
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			log.Printf("owner index: read %s: %v", f, err)
			continue
		}
		set := make(map[string]struct{})
		for _, line := range strings.Fields(string(data)) {
			set[line] = struct{}{}
		}
		o.byVM[strings.TrimSuffix(filepath.Base(f), ".cids")] = set
	}
	return o
}

func (o *ownerIndex) path(vmId string) string {
	// The id comes from the network; never let it leave the directory.
	return filepath.Join(o.dir, filepath.Base(vmId)+".cids")
}

func (o *ownerIndex) add(vmId string, cids ...string) error {
	if vmId == "" {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	set, ok := o.byVM[vmId]
	if !ok {
		set = make(map[string]struct{})
		o.byVM[vmId] = set
	}
	cids = slices.DeleteFunc(slices.Clone(cids), func(c string) bool { _, ok := set[c]; return ok })
	if len(cids) == 0 {
		return nil
	}
	f, err := os.OpenFile(o.path(vmId), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("owner index: VM %s: %w", vmId, err)
	}
	defer f.Close()
	_, err = f.WriteString(strings.Join(cids, "\n") + "\n")
	if err == nil {
		err = f.Sync() // like the block itself: see setup
	}
	if err != nil {
		return fmt.Errorf("owner index: VM %s: %w", vmId, err)
	}
	for _, c := range cids {
		set[c] = struct{}{}
	}
	return nil
}

// remove takes blocks off a VM's list and returns those that no other VM uses.
func (o *ownerIndex) remove(vmId string, cids []string) []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	set := o.byVM[vmId]
	for _, c := range cids {
		delete(set, c)
	}
	if len(set) == 0 {
		delete(o.byVM, vmId)
		if err := os.Remove(o.path(vmId)); err != nil && !os.IsNotExist(err) {
			log.Printf("owner index: VM %s: %v", vmId, err)
		}
	} else if err := writeFileAtomic(o.path(vmId), []byte(strings.Join(keys(set), "\n")+"\n")); err != nil {
		log.Printf("owner index: VM %s: %v", vmId, err)
	}

	var unused []string
	for _, c := range cids {
		used := false
		for _, other := range o.byVM {
			if _, used = other[c]; used {
				break
			}
		}
		if !used {
			unused = append(unused, c)
		}
	}
	return unused
}

func (o *ownerIndex) list(vmId string) []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return keys(o.byVM[vmId])
}

func (o *ownerIndex) vmIds() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return keys(o.byVM)
}

// owners returns block → the VMs it belongs to.
func (o *ownerIndex) owners() map[string][]string {
	o.mu.Lock()
	defer o.mu.Unlock()
	result := make(map[string][]string)
	for vmId, set := range o.byVM {
		for c := range set {
			result[c] = append(result[c], vmId)
		}
	}
	return result
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync() // or a sudden stop could leave an empty file under the new name
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// ownerMetadata is what this store knows about a VM besides its blocks
// (owners/{vmId}.meta).
type ownerMetadata struct {
	ReplicationFactor int       `json:"replicationFactor"`
	ManifestVersion   int       `json:"manifestVersion"`
	LastUpdated       time.Time `json:"lastUpdated"`
	// Confirmation is the newest one from the VM's own store.
	Confirmation *signedConfirmation `json:"confirmation,omitempty"`
}

func (n *BlockNode) metaPath(vmId string) string {
	return filepath.Join(n.cfg.StorageDir, OwnersSubdir, filepath.Base(vmId)+".meta")
}

func (n *BlockNode) loadOwnerMeta(vmId string) (meta ownerMetadata, ok bool) {
	data, err := os.ReadFile(n.metaPath(vmId))
	if vmId == "" || err != nil || json.Unmarshal(data, &meta) != nil {
		return ownerMetadata{}, false
	}
	return meta, true
}

func (n *BlockNode) saveOwnerMeta(vmId string, meta ownerMetadata) error {
	old, ok := n.loadOwnerMeta(vmId)
	if meta.LastUpdated = old.LastUpdated; vmId == "" || ok && reflect.DeepEqual(old, meta) {
		return nil
	}
	meta.LastUpdated = time.Now().UTC()
	data, _ := json.Marshal(meta)
	return writeFileAtomic(n.metaPath(vmId), data)
}

// ═══════════════════════════════════════════════════════════════════
// VMs that run on this node
// ═══════════════════════════════════════════════════════════════════

// hostedVM says which blocks a VM on this node still needs. The node agent sends the
// full block list of each version; nobody else knows which blocks are outdated.
type hostedVM struct {
	Version int `json:"version"`
	// FirstVersion is the first one whose list is known here.
	FirstVersion int `json:"firstVersion"`
	// ConfirmedVersion is the one that the orchestrator would rebuild the VM from: 0 if
	// there is none, nil if the node agent could not find out.
	ConfirmedVersion *int `json:"confirmedVersion"`
	// LastVersion: block → the newest version that uses it.
	LastVersion map[string]int `json:"lastVersion"`
	// Confirmation is the newest one of this store, see confirm.go.
	Confirmation *signedConfirmation `json:"confirmation,omitempty"`
	// Of the current version:
	Lists       []string `json:"lists,omitempty"`
	BlockSizeKB int      `json:"blockSizeKb,omitempty"`
	TotalBytes  int64    `json:"totalBytes,omitempty"`

	announced int    // version that the stores with the copies were told about
	toldNext  string // store that the VM is moving to, as it was told last
}

// update takes over the block list of a new version. False: it is of no use.
func (h *hostedVM) update(version int, confirmed *int, cids []string) bool {
	if version < h.Version {
		if confirmed == nil {
			return false // the node agent lost count and can't reach the orchestrator to continue it
		}
		h.LastVersion, h.Confirmation = nil, nil
	}
	if h.LastVersion == nil {
		h.LastVersion = make(map[string]int, len(cids))
		h.FirstVersion = version
	}
	h.Version, h.ConfirmedVersion = version, confirmed
	for _, c := range cids {
		h.LastVersion[c] = max(h.LastVersion[c], version)
	}
	return true
}

// oldest returns the oldest version that a rebuild can ask for, 0 if none is confirmed. Not
// known while the orchestrator's own word counts and nobody could ask it.
func (h *hostedVM) oldest(storesConfirm bool) (version int, known bool) {
	own := h.Confirmation.read()
	version = own.Version
	// Without its lists the orchestrator can't use a confirmation that it didn't witness.
	if h.ConfirmedVersion == nil && (!storesConfirm || len(own.Lists) == 0) {
		return 0, false
	}
	if c := h.ConfirmedVersion; c != nil && *c > 0 && (version == 0 || *c < version) {
		version = *c
	}
	return version, true
}

// forget drops blocks that no version needs any more.
func (h *hostedVM) forget(storesConfirm bool) {
	if !h.complete(storesConfirm) {
		return
	}
	oldest, _ := h.oldest(storesConfirm)
	if oldest == 0 {
		oldest = h.Version - 1 // someone may be confirming it right now
	}
	for c, v := range h.LastVersion {
		if v < oldest {
			delete(h.LastVersion, c)
		}
	}
}

// complete: the lists cover everything a rebuild can ask for, so other blocks of this VM
// are outdated. Not so while the confirmed version is older than the first list: its
// blocks are not known here then.
func (h *hostedVM) complete(storesConfirm bool) bool {
	c, known := h.oldest(storesConfirm)
	return known && (c >= h.FirstVersion || c == 0 && h.Version > h.FirstVersion)
}

// blocks returns those of the current version, and older ones that are still needed.
func (h *hostedVM) blocks() (current, older []string) {
	current = make([]string, 0, len(h.LastVersion))
	for c, v := range h.LastVersion {
		if v >= h.Version {
			current = append(current, c)
		} else {
			older = append(older, c)
		}
	}
	return
}

func (n *BlockNode) hostedPath(vmId string) string {
	return filepath.Join(n.cfg.StorageDir, OwnersSubdir, filepath.Base(vmId)+".hosted.json")
}

func loadHosted(dir string) map[string]*hostedVM {
	result := make(map[string]*hostedVM)
	files, _ := filepath.Glob(filepath.Join(dir, "*.hosted.json"))
	for _, f := range files {
		data, err := os.ReadFile(f)
		h := &hostedVM{}
		if err != nil || json.Unmarshal(data, h) != nil {
			log.Printf("hosted VMs: cannot read %s", f)
			continue
		}
		result[strings.TrimSuffix(filepath.Base(f), ".hosted.json")] = h
	}
	return result
}

// setHosted records a new version of a VM on this node and deletes its outdated blocks.
func (n *BlockNode) setHosted(ctx context.Context, m *ResourceManifest) {
	n.deleteMu.Lock()
	defer n.deleteMu.Unlock()
	n.hostedMu.Lock()
	h, ok := n.hosted[m.ResourceID]
	if !ok {
		h = &hostedVM{}
		n.hosted[m.ResourceID] = h
	}
	if h.update(m.Version, m.ConfirmedVersion, append(slices.Clone(m.ChunkCIDs), m.Lists...)) {
		h.Lists, h.BlockSizeKB, h.TotalBytes = m.Lists, m.BlockSizeKB, m.TotalBytes
	}
	if err := n.saveHosted(m.ResourceID, h); err != nil {
		log.Printf("hosted VMs: VM %s: %v", m.ResourceID, err)
	}
	n.hostedMu.Unlock()
	n.dropOutdatedHosted(ctx, m.ResourceID)
	n.toLookAt.add(m.ResourceID)
}

// saveHosted: the caller holds hostedMu.
func (n *BlockNode) saveHosted(vmId string, h *hostedVM) error {
	h.forget(n.guests.doStoresConfirm())
	data, _ := json.Marshal(h)
	return writeFileAtomic(n.hostedPath(vmId), data)
}

// dropOutdatedHosted: the caller holds deleteMu.
func (n *BlockNode) dropOutdatedHosted(ctx context.Context, vmId string) {
	if a, ok := n.hostedAnswer(vmId); ok && a.Complete {
		n.dropOutdated(ctx, vmId, a.CIDs, a.Older)
	}
}

// hostedAnswer describes a VM on this node to the other stores.
func (n *BlockNode) hostedAnswer(vmId string) (a ownerAnswer, ok bool) {
	n.hostedMu.Lock()
	defer n.hostedMu.Unlock()
	h, ok := n.hosted[vmId]
	if !ok {
		return
	}
	a = ownerAnswer{VMId: vmId, Hosting: true, Complete: h.complete(n.guests.doStoresConfirm()), Version: h.Version, Confirmation: h.Confirmation}
	a.CIDs, a.Older = h.blocks()
	return a, true
}

// notePushed: a block for a version whose list is still to come must not count as outdated.
func (n *BlockNode) notePushed(vmId, cidStr string, version int) {
	n.hostedMu.Lock()
	defer n.hostedMu.Unlock()
	if h, ok := n.hosted[vmId]; ok && version > h.Version {
		h.LastVersion[cidStr] = version
	}
}

func (n *BlockNode) forgetHosted(vmId string) {
	n.hostedMu.Lock()
	delete(n.hosted, vmId)
	n.hostedMu.Unlock()
	if err := os.Remove(n.hostedPath(vmId)); err != nil && !os.IsNotExist(err) {
		log.Printf("hosted VMs: VM %s: %v", vmId, err)
	}
}

// ═══════════════════════════════════════════════════════════════════
// Deleting a VM's blocks
// ═══════════════════════════════════════════════════════════════════

// keepBlock stores a block for a VM. Version is that of the manifest it will be part of,
// 0 if it doesn't come from the node agent.
func (n *BlockNode) keepBlock(ctx context.Context, blk blocks.Block, vmId string, version int) error {
	n.deleteMu.RLock()
	defer n.deleteMu.RUnlock()
	if err := n.bstore.Put(ctx, blk); err != nil {
		return err
	}
	cidStr := blk.Cid().String()
	n.touchBlock(cidStr, int64(len(blk.RawData())))
	n.notePushed(vmId, cidStr, version)
	return n.owners.add(vmId, cidStr)
}

// keepIfHere lists a block under a VM if this store has it already.
func (n *BlockNode) keepIfHere(ctx context.Context, c cid.Cid, vmId string) bool {
	n.deleteMu.RLock()
	defer n.deleteMu.RUnlock()
	has, _ := n.bstore.Has(ctx, c)
	if has {
		if err := n.owners.add(vmId, c.String()); err != nil {
			log.Print(err)
		}
	}
	return has
}

// dropOutdated deletes the blocks kept for a VM that are in neither list. The caller
// holds deleteMu.
func (n *BlockNode) dropOutdated(ctx context.Context, vmId string, current, older []string) {
	needed := make(map[string]struct{}, len(current)+len(older))
	for _, list := range [][]string{current, older} {
		for _, c := range list {
			needed[c] = struct{}{}
		}
	}
	var outdated []string
	for _, c := range n.owners.list(vmId) {
		if _, ok := needed[c]; !ok {
			outdated = append(outdated, c)
		}
	}
	if len(outdated) == 0 {
		return
	}
	deleted := n.deleteBlocks(ctx, n.owners.remove(vmId, outdated))
	log.Printf("VM %s: %d outdated blocks, %d deleted (the rest belongs to other VMs)", vmId, len(outdated), deleted)
	n.diagLog.Add("outdated_deleted", map[string]interface{}{"vmId": vmId, "blocks": deleted})
}

func (n *BlockNode) spareBlocks(vmId string) []string {
	n.spareMu.Lock()
	defer n.spareMu.Unlock()
	return keys(n.spare[vmId])
}

// dropSpare deletes the blocks of a VM that this store doesn't have to keep and that
// `copies` other stores keep. `kept` says how many do.
//
// Stores can disagree for a while about who comes first, and must not delete a block
// because of each other. So a store first tells the others that it may delete a block, and
// deletes it in a later round, after new answers. Whoever is second to say so sees the
// first one's word, doesn't count on its copy, and keeps its own.
func (n *BlockNode) dropSpare(ctx context.Context, vmId string, copies int, needed func(cid string) bool, kept map[string]int) {
	n.deleteMu.Lock()
	defer n.deleteMu.Unlock()
	n.spareMu.Lock()
	said := n.spare[vmId]
	n.spareMu.Unlock()

	spare := make(map[string]struct{})
	var now []string
	for _, c := range n.owners.list(vmId) {
		if needed(c) {
			continue
		}
		if _, ok := said[c]; ok && kept[c] >= copies {
			now = append(now, c)
		} else {
			spare[c] = struct{}{}
		}
	}
	if len(now) > 0 {
		deleted := n.deleteBlocks(ctx, n.owners.remove(vmId, now))
		log.Printf("VM %s: %d blocks are kept by other stores now, %d deleted here (the rest belongs to other VMs)", vmId, len(now), deleted)
		n.diagLog.Add("spare_deleted", map[string]interface{}{"vmId": vmId, "blocks": deleted})
	}
	n.spareMu.Lock()
	if len(spare) > 0 {
		n.spare[vmId] = spare
	} else {
		delete(n.spare, vmId)
	}
	n.spareMu.Unlock()
}

func (n *BlockNode) deleteOwnerBlocks(ctx context.Context, vmId string) {
	n.deleteMu.Lock()
	defer n.deleteMu.Unlock()
	n.forgetHosted(vmId)
	n.spareMu.Lock()
	delete(n.spare, vmId)
	n.spareMu.Unlock()
	_ = os.Remove(n.metaPath(vmId))
	all := n.owners.list(vmId)
	deleted := n.deleteBlocks(ctx, n.owners.remove(vmId, all))
	log.Printf("VM %s removed: deleted %d of its %d blocks (the rest belongs to other VMs)", vmId, deleted, len(all))
}

func (n *BlockNode) deleteBlocks(ctx context.Context, cids []string) int {
	deleted := 0
	for _, cidStr := range cids {
		c, err := cid.Decode(cidStr)
		if err != nil {
			continue
		}
		if err := n.bstore.DeleteBlock(ctx, c); err != nil {
			log.Printf("delete block %s: %v", cidShort(cidStr), err)
			continue
		}
		n.forgetBlock(cidStr)
		deleted++
	}
	return deleted
}

// dropDamaged deletes a block whose content has changed on the disk. As long as this store
// said that it has the block, nobody would send it again. Now the node agent does, or the
// next sync gets it from another store.
func (n *BlockNode) dropDamaged(ctx context.Context, c cid.Cid) {
	n.deleteMu.Lock()
	defer n.deleteMu.Unlock()
	if _, err := n.bstore.Get(ctx, c); !errors.Is(err, blockstore.ErrHashMismatch) {
		return // it was replaced meanwhile
	}
	cidStr := c.String()
	for _, vmId := range n.owners.owners()[cidStr] {
		n.owners.remove(vmId, []string{cidStr})
	}
	n.deleteBlocks(ctx, []string{cidStr})
	log.Printf("block %s was damaged on the disk: deleted", cidShort(cidStr))
	n.diagLog.Add("damaged", map[string]interface{}{"cid": cidShort(cidStr)})
}

// ── GET /owners ──────────────────────────────────────────────────────────────

func (n *BlockNode) handleOwnerList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET only", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"vmIds": n.knownVMs()})
}

// knownVMs: a VM on this node counts even while its blocks are missing here.
func (n *BlockNode) knownVMs() []string {
	ids := make(map[string]struct{})
	for _, id := range n.owners.vmIds() {
		ids[id] = struct{}{}
	}
	n.hostedMu.Lock()
	for id := range n.hosted {
		ids[id] = struct{}{}
	}
	n.hostedMu.Unlock()
	return keys(ids)
}

// ownerAnswer is the reply to GET /owners/{vmId}. A store of an earlier release sends
// only vmId and cids.
type ownerAnswer struct {
	VMId string `json:"vmId"`
	// CIDs: from the VM's own node, all blocks of the current version, held there or
	// not. From any other store, the blocks it holds for the VM.
	CIDs []string `json:"cids"`
	// Spare: those of CIDs that this store may delete, so nobody counts on them.
	Spare             []string `json:"spare,omitempty"`
	Hosting           bool     `json:"hosting,omitempty"`  // the VM runs on this node
	Complete          bool     `json:"complete,omitempty"` // blocks in neither list are outdated
	Older             []string `json:"older,omitempty"`    // of earlier versions, still needed
	Version           int      `json:"version,omitempty"`
	ReplicationFactor int      `json:"replicationFactor,omitempty"`
	// Confirmation: the newest one of the VM's own store.
	Confirmation *signedConfirmation `json:"confirmation,omitempty"`

	// For a reader who asked for changes, see lists.go.
	List    string   `json:"list,omitempty"`
	State   int      `json:"state,omitempty"`
	Changes bool     `json:"changes,omitempty"` // the lists contain only what is new
	Gone    []string `json:"gone,omitempty"`
	Sum     string   `json:"sum,omitempty"`
}

// ── GET|DELETE /owners/{vmId} ────────────────────────────────────────────────

func (n *BlockNode) handleOwnerOps(w http.ResponseWriter, r *http.Request) {
	vmId := strings.TrimSpace(strings.TrimPrefix(r.URL.Path, "/owners/"))
	if vmId == "" {
		http.Error(w, "missing vmId", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		n.getOwner(w, vmId, r.URL.Query())
	case http.MethodDelete:
		n.deleteOwnerBlocks(r.Context(), vmId)
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (n *BlockNode) getOwner(w http.ResponseWriter, vmId string, query url.Values) {
	meta, _ := n.loadOwnerMeta(vmId)
	answer, hosting := n.hostedAnswer(vmId)
	if !hosting {
		answer = ownerAnswer{VMId: vmId, CIDs: n.owners.list(vmId), Spare: n.spareBlocks(vmId), Version: meta.ManifestVersion, Confirmation: meta.Confirmation}
		if len(answer.CIDs) == 0 {
			http.Error(w, "vmId not found", http.StatusNotFound)
			return
		}
	}
	answer.ReplicationFactor = meta.ReplicationFactor
	if query.Has("list") {
		n.answerChanges(query, &answer)
	}
	data, _ := json.Marshal(answer)
	w.Header().Set("Content-Type", "application/json")
	writeSlowly(w, data)
}
