package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multihash"
)

// ═══════════════════════════════════════════════════════════════════
// Counting and confirming copies
// ═══════════════════════════════════════════════════════════════════
//
// The store on a VM's own node knows all blocks of the current version. It asks the stores
// that keep the VM which of them they have. When every block has its copies, a lost VM can
// be rebuilt from this version, and the store says so in a signed confirmation. It is kept
// next to the copies, together with the list of which block belongs where on the disk. So
// everything a rebuild needs is there without the VM's own node.

// confirmation says that one version of a VM is safe on other nodes.
type confirmation struct {
	VMID    string `json:"vmId"`
	Version int    `json:"version"`
	// Copies that each block has. Fewer than the customer asked for if there aren't enough
	// stores.
	Copies int `json:"copies"`
	Blocks int `json:"blocks"` // different ones, without Lists
	// Lists: blocks whose lines say "<place on the disk in bytes> <block>". What isn't
	// listed is zeros. Empty if the node agent didn't say where the blocks belong.
	Lists       []string       `json:"lists"`
	BlockSizeKB int            `json:"blockSizeKb"`
	TotalBytes  int64          `json:"totalBytes"`
	Holders     map[string]int `json:"holders"` // store → how many of the blocks it has
	Host        string         `json:"host"`    // the store that counted and signed
	CountedAt   time.Time      `json:"countedAt"`
}

// signedConfirmation keeps the exact bytes that were signed.
type signedConfirmation struct {
	Statement []byte `json:"statement"`
	Signature []byte `json:"signature"`
}

// The same key also proves the store's identity to others. The prefix makes sure that a
// signature made for one can't be used as the other.
const confirmationPrefix = "decloud: copies confirmed\n"

func (n *BlockNode) sign(c confirmation) (*signedConfirmation, error) {
	key := n.host.Peerstore().PrivKey(n.host.ID())
	if key == nil {
		return nil, errors.New("no key")
	}
	statement, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	signature, err := key.Sign([]byte(confirmationPrefix + string(statement)))
	return &signedConfirmation{statement, signature}, err
}

// open returns what `host` confirmed about a VM, or an error if it didn't.
func (s *signedConfirmation) open(vmId, host string) (c confirmation, err error) {
	id, err := peer.Decode(host)
	if err != nil {
		return
	}
	key, err := id.ExtractPublicKey()
	if err != nil {
		return
	}
	if ok, err := key.Verify([]byte(confirmationPrefix+string(s.Statement)), s.Signature); err != nil || !ok {
		return c, errors.New("wrong signature")
	}
	if err = json.Unmarshal(s.Statement, &c); err == nil && (c.VMID != vmId || c.Host != host) {
		err = errors.New("it is about something else")
	}
	return
}

// read returns a confirmation from this store's own disk.
func (s *signedConfirmation) read() (c confirmation) {
	if s != nil {
		_ = json.Unmarshal(s.Statement, &c)
	}
	return
}

// blocksPerList keeps a list block well under 1 MB. Each one covers a fixed part of the disk,
// so a change in one place doesn't change the others.
const blocksPerList = 8192

// blockLists writes down which block belongs where on the disk.
func blockLists(places map[int64]string, blockSize int64) (lists []blocks.Block, err error) {
	parts := make(map[int64]*strings.Builder)
	for _, at := range slices.Sorted(maps.Keys(places)) {
		part := at / (blocksPerList * blockSize)
		if parts[part] == nil {
			parts[part] = &strings.Builder{}
		}
		fmt.Fprintf(parts[part], "%d %s\n", at, places[at])
	}
	for _, part := range slices.Sorted(maps.Keys(parts)) {
		data := []byte(parts[part].String())
		hash, err := multihash.Sum(data, multihash.SHA2_256, -1)
		if err != nil {
			return nil, err
		}
		list, err := blocks.NewBlockWithCid(data, cid.NewCidV1(cid.Raw, hash))
		if err != nil {
			return nil, err
		}
		lists = append(lists, list)
	}
	return
}

// keepLists stores the lists of a new version. They are copied, counted and deleted like
// all its other blocks.
func (n *BlockNode) keepLists(ctx context.Context, m *ResourceManifest) error {
	if len(m.ChunkMap) == 0 {
		return nil
	}
	lists, err := blockLists(m.ChunkMap, int64(max(m.BlockSizeKB, 1))*1024)
	if err != nil {
		return err
	}
	for _, list := range lists {
		if err := n.keepBlock(ctx, list, m.ResourceID, m.Version); err != nil {
			return err
		}
		n.announceToDHT(list.Cid())
		m.Lists = append(m.Lists, list.Cid().String())
	}
	return nil
}

// countCopies checks the current version of a VM on this node and confirms it if it can.
func (n *BlockNode) countCopies(ctx context.Context, vm guestVM, stores []store) {
	n.hostedMu.Lock()
	h, ok := n.hosted[vm.VMID]
	if !ok {
		n.hostedMu.Unlock()
		return
	}
	current, _ := h.blocks()
	c := confirmation{VMID: vm.VMID, Version: h.Version, Blocks: len(current) - len(h.Lists), Lists: h.Lists,
		BlockSizeKB: h.BlockSizeKB, TotalBytes: h.TotalBytes, Host: vm.Host, Holders: make(map[string]int)}
	announced := h.announced
	h.announced = h.Version
	toldNext := h.toldNext
	h.toldNext = vm.Next
	before := h.Confirmation.read()
	n.hostedMu.Unlock()

	order := n.guests.order(vm, stores)
	keepers := front(order, vm.copiesIn(order))
	// The copy for the node that the VM is moving to becomes the VM itself, so it doesn't count
	// as one of its copies, unless there can't be another.
	counted, enough := order, vm.Copies
	if vm.copiesIn(order) > vm.Copies {
		if vm.Copies > 0 && len(order) > 1 {
			counted = order[1:]
		} else {
			counted, enough = order[:1], 1
		}
	}
	answers := n.readLists(ctx, vm.VMID, front(counted, enough))
	copies := countHeld(current, answers, c.Holders)
	c.Copies = enough
	for _, cidStr := range current {
		c.Copies = min(c.Copies, copies[cidStr])
	}
	// Where there are fewer stores than copies, these are all there can be.
	news := announced != c.Version
	if c.Copies > 0 && c.Copies >= min(enough, len(counted)) && len(current) > 0 &&
		(before.Version != c.Version || before.Copies != c.Copies || !maps.Equal(before.Holders, c.Holders)) {
		if err := n.confirm(ctx, c, current); err != nil {
			log.Printf("VM %s: version %d has its copies, but isn't confirmed: %v", vm.VMID, c.Version, err)
		} else {
			news = true
		}
	}
	if news {
		n.sendNews(ctx, vm.VMID, keepers)
	} else if vm.Next != toldNext && vm.copiesIn(order) > vm.Copies {
		n.sendNews(ctx, vm.VMID, order[:1]) // it may not know yet that the VM is coming
	}
}

// countHeld returns how many stores have each block for good, and notes in `holders` how
// many blocks each store has.
func countHeld(current []string, answers map[string]ownerAnswer, holders map[string]int) map[string]int {
	copies := make(map[string]int)
	for id, a := range answers {
		if a.Hosting { // its own claim about the VM, not a copy
			continue
		}
		held := marksOf(a)
		for _, cidStr := range current {
			if held[cidStr] == markHeld { // not one that it may delete
				copies[cidStr]++
				holders[id]++
			}
		}
	}
	return copies
}

func (n *BlockNode) confirm(ctx context.Context, c confirmation, current []string) error {
	c.CountedAt = time.Now().UTC()
	signed, err := n.sign(c)
	if err != nil {
		return err
	}
	n.deleteMu.Lock()
	defer n.deleteMu.Unlock()
	n.hostedMu.Lock()
	h, ok := n.hosted[c.VMID]
	for _, cidStr := range current { // a newer version may have come and made them outdated
		if ok {
			_, ok = h.LastVersion[cidStr]
		}
	}
	if !ok {
		n.hostedMu.Unlock()
		return errors.New("its blocks are outdated by now")
	}
	previous := h.Confirmation
	h.Confirmation = signed
	err = n.saveHosted(c.VMID, h)
	if err != nil {
		h.Confirmation = previous
	}
	n.hostedMu.Unlock()
	if err != nil {
		return err
	}
	log.Printf("VM %s: version %d confirmed, %d blocks with %d copies", c.VMID, c.Version, c.Blocks, c.Copies)
	n.diagLog.Add("confirmed", map[string]interface{}{"vmId": c.VMID, "version": c.Version, "copies": c.Copies})
	n.dropOutdatedHosted(ctx, c.VMID)
	return nil
}

// takeConfirmation keeps the confirmation of the VM's own store next to the copy.
func (n *BlockNode) takeConfirmation(vm guestVM, signed *signedConfirmation, meta *ownerMetadata) {
	if signed == nil {
		return
	}
	c, err := signed.open(vm.VMID, vm.Host)
	if err != nil {
		log.Printf("VM %s: confirmation from %s refused: %v", vm.VMID, cidShort(vm.Host), err)
		return
	}
	if c.Version >= meta.Confirmation.read().Version {
		meta.Confirmation = signed
	}
}

// ── GET /confirmations ───────────────────────────────────────────────────────

// handleConfirmations returns the newest confirmation that this store has of each VM, of
// those on its own node as well as of those it keeps copies of.
func (n *BlockNode) handleConfirmations(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET only", http.StatusMethodNotAllowed)
		return
	}
	all := make(map[string]*signedConfirmation)
	for _, vmId := range n.knownVMs() {
		meta, _ := n.loadOwnerMeta(vmId)
		newest := meta.Confirmation
		n.hostedMu.Lock()
		if h, ok := n.hosted[vmId]; ok && h.Confirmation.read().Version >= newest.read().Version && h.Confirmation != nil {
			newest = h.Confirmation
		}
		n.hostedMu.Unlock()
		if newest != nil {
			all[vmId] = newest
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"confirmations": all})
}

// ── News between stores ──────────────────────────────────────────────────────

// sendNews tells stores to look at a VM again: its own store, that there is a new version or
// confirmation; a store that keeps it, that it has everything now. News only saves waiting
// for the next round, so nothing depends on whether it arrives.
func (n *BlockNode) sendNews(ctx context.Context, vmId string, to []store) {
	n.mu.Lock()
	n.diag.NewsSent += int64(len(to))
	n.diag.LastNewsSentAt = time.Now()
	n.mu.Unlock()
	forEach(to, func(s store) {
		if _, err := n.askStore(ctx, http.MethodPost, s.id, "/news/"+url.PathEscape(vmId), nil); err != nil {
			n.diagLog.Add("news_fail", map[string]interface{}{"to": cidShort(s.id), "error": err.Error()})
		}
	})
}

func (n *BlockNode) getNews(w http.ResponseWriter, from, vmId string) {
	n.mu.Lock()
	n.diag.NewsReceived++
	n.diag.LastNewsReceivedAt = time.Now()
	n.mu.Unlock()
	vm, ok := n.guests.vm(vmId)
	if !ok || vm.Host != from && vm.Host != n.self().id { // new here, or moved, or a false claim
		n.guests.ask()
		return
	}
	n.toLookAt.add(vmId)
}
