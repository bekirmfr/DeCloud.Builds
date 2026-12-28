package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"testing"
	"time"

	"context"

	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

func TestMain(m *testing.M) {
	HeartbeatInterval = time.Second
	SyncInterval = 2 * time.Second
	joinRetry, joinInterval = time.Second, 2*time.Second
	connsPerAddress = 100
	guestListPause = 300 * time.Millisecond
	GuestListInterval = 2 * time.Second
	if os.Getenv("BLOCKSTORE_TEST_LOG") == "" {
		log.SetOutput(io.Discard)
	}
	os.Exit(m.Run())
}

func cidOf(data []byte) cid.Cid {
	hash, _ := multihash.Sum(data, multihash.SHA2_256, -1)
	return cid.NewCidV1(cid.Raw, hash)
}

// testList: store-0 to store-(n-1), one owner and one place each if not told otherwise.
func testList(count int, change func(i int, s *guestStore)) (*guestList, []store) {
	var list guestAnswer
	var live []store
	for i := 0; i < count; i++ {
		s := guestStore{PeerID: fmt.Sprint("store-", i), Owner: i, Place: i}
		if change != nil {
			change(i, &s)
		}
		list.Stores = append(list.Stores, s)
		live = append(live, store{id: s.PeerID})
	}
	g := &guestList{}
	g.set(list)
	return g, live
}

func ids(stores []store) (result []string) {
	for _, s := range stores {
		result = append(result, s.id)
	}
	return
}

func TestOrder(t *testing.T) {
	vm := guestVM{VMID: testVM, Host: "store-0", Copies: 3}
	g, live := testList(10, nil)
	order := ids(g.order(vm, live))
	if len(order) != 9 || slices.Contains(order, "store-0") {
		t.Errorf("not everyone but the VM's own node: %v", order)
	}
	slices.Reverse(live)
	if again := ids(g.order(vm, live)); !slices.Equal(order, again) {
		t.Errorf("%v, and in another sequence %v", order, again)
	}

	t.Run("one less changes nothing for the others", func(t *testing.T) {
		left := slices.DeleteFunc(slices.Clone(live), func(s store) bool { return s.id == order[1] })
		if again := ids(g.order(vm, left)); !slices.Equal(again, slices.Delete(slices.Clone(order), 1, 2)) {
			t.Errorf("%v became %v", order, again)
		}
	})
	t.Run("different owners first", func(t *testing.T) {
		// Two nodes each for five owners. store-1 has the same one as the VM's own node.
		g, live := testList(10, func(i int, s *guestStore) { s.Owner = i / 2 })
		order := ids(g.order(vm, live))
		owners := map[int]bool{0: true}
		for _, id := range order[:4] {
			owner := g.stores[id].Owner
			if owners[owner] {
				t.Errorf("owner %d comes twice in %v", owner, order[:4])
			}
			owners[owner] = true
		}
		if len(order) != 9 {
			t.Errorf("the others must follow, in case there are too few owners: %v", order)
		}
	})
	t.Run("location rules", func(t *testing.T) {
		for _, tc := range []struct {
			places []int
			want   int
		}{{nil, 9}, {[]int{}, 0}, {[]int{0, 4, 7}, 2}} {
			vm := vm
			vm.Places = tc.places
			if order := g.order(vm, live); len(order) != tc.want {
				t.Errorf("places %v: %v", tc.places, ids(order))
			}
		}
	})
	t.Run("a store that isn't on the list", func(t *testing.T) {
		if order := ids(g.order(vm, append(live, store{id: "stranger"}))); slices.Contains(order, "stranger") {
			t.Error(order)
		}
	})
	t.Run("load is spread", func(t *testing.T) {
		g, live := testList(100, nil)
		load := make(map[string]int)
		for i := 0; i < 1000; i++ {
			vm := guestVM{VMID: fmt.Sprint("vm-", i), Host: fmt.Sprint("store-", i%100), Copies: 1}
			load[g.order(vm, live)[0].id]++
		}
		for id, vms := range load {
			if vms > 25 { // 10 on average
				t.Errorf("%s keeps %d VMs", id, vms)
			}
		}
	})
}

// Every store decides alone. Together they must keep each block exactly as often as asked.
func TestEveryBlockHasExactlyItsKeepers(t *testing.T) {
	for _, tc := range []struct{ stores, copies, full, want int }{
		{1, 1, 0, 1}, {2, 1, 0, 1}, {3, 2, 0, 2}, {10, 1, 0, 1}, {10, 3, 0, 3}, {50, 3, 0, 3},
		{2, 3, 0, 2},  // fewer stores than copies: all of them
		{10, 3, 4, 3}, // full stores are passed over
	} {
		order := make([]store, tc.stores)
		for i := range order {
			order[i] = store{id: fmt.Sprint(i), full: i < tc.full}
		}
		for held := 0; held <= tc.full; held++ { // full stores that have the block
			has := func(id string) bool { return id < fmt.Sprint(held) }
			keepers := 0
			for _, s := range order {
				if needed(order, s.id, tc.copies, has) && (!s.full || has(s.id)) {
					keepers++
				}
			}
			if keepers != tc.want {
				t.Errorf("%+v, %d full ones have it: %d keepers", tc, held, keepers)
			}
			if f := front(order, tc.copies); len(f) != min(tc.full+tc.copies, tc.stores) {
				t.Errorf("%+v: %d stores in front", tc, len(f))
			}
		}
	}
}

// "Nowhere" must not turn into "anywhere" on the disk.
func TestListOnDisk(t *testing.T) {
	cfg := Config{StorageDir: t.TempDir()}
	g := newGuestList(cfg)
	g.fetch = func(context.Context) (guestAnswer, error) {
		return guestAnswer{VMs: []guestVM{{VMID: "nowhere", Places: []int{}}, {VMID: "anywhere"}, {VMID: "two", Places: []int{1, 2}}}}, nil
	}
	if _, err := g.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	read := newGuestList(cfg)
	for id, want := range map[string]bool{"nowhere": false, "anywhere": true, "two": true} {
		if vm, ok := read.vm(id); !ok || vm.allows(guestStore{Place: 1}) != want {
			t.Errorf("%s: %+v", id, vm)
		}
	}
}

func TestOutdatedBlocks(t *testing.T) {
	type version struct {
		number    int
		confirmed int // -1: the node agent doesn't know
		cids      []string
	}
	for _, tc := range []struct {
		name           string
		versions       []version
		current, older []string
		complete       bool
	}{
		{"first version, nothing confirmed",
			[]version{{1, 0, []string{"a", "b"}}}, []string{"a", "b"}, nil, false},
		{"confirmed version stays",
			[]version{{1, 0, []string{"a", "b"}}, {2, 1, []string{"a", "c"}}, {3, 1, []string{"a", "d"}}},
			[]string{"a", "d"}, []string{"b", "c"}, true},
		{"older than confirmed goes",
			[]version{{1, 0, []string{"a", "b"}}, {2, 1, []string{"a", "c"}}, {3, 2, []string{"a", "d"}}},
			[]string{"a", "d"}, []string{"c"}, true},
		{"nothing confirmed: the previous one stays",
			[]version{{1, 0, []string{"a"}}, {2, 0, []string{"b"}}, {3, 0, []string{"c"}}},
			[]string{"c"}, []string{"b"}, true},
		{"orchestrator away: everything stays",
			[]version{{1, 0, []string{"a"}}, {2, 1, []string{"b"}}, {3, -1, []string{"c"}}},
			[]string{"c"}, []string{"a", "b"}, false},
		{"confirmed version is older than the first list",
			[]version{{8, 5, []string{"a"}}, {9, 5, []string{"b"}}}, []string{"b"}, []string{"a"}, false},
		{"a block that comes back is current",
			[]version{{1, 0, []string{"a"}}, {2, 1, []string{"b"}}, {3, 2, []string{"a"}}},
			[]string{"a"}, []string{"b"}, true},
		{"count starts again while the orchestrator is away",
			[]version{{8, 7, []string{"a"}}, {1, -1, []string{"b"}}}, []string{"a"}, nil, false},
		{"count starts again",
			[]version{{8, 8, []string{"a"}}, {1, 0, []string{"b"}}}, []string{"b"}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &hostedVM{}
			for _, v := range tc.versions {
				confirmed := &v.confirmed
				if v.confirmed < 0 {
					confirmed = nil
				}
				h.update(v.number, confirmed, v.cids)
				h.forget(false)
			}
			current, older := h.blocks()
			slices.Sort(current)
			slices.Sort(older)
			if !slices.Equal(current, tc.current) || !slices.Equal(older, tc.older) || h.complete(false) != tc.complete {
				t.Errorf("current %v, older %v, complete %v", current, older, h.complete(false))
			}
		})
	}
}

func fetchURL(url string, c cid.Cid, stall time.Duration) (blocks.Block, error) {
	data, err := askPeer(context.Background(), http.DefaultClient, http.MethodGet, url, nil, stall)
	if err != nil {
		return nil, err
	}
	return checkedBlock(data, c)
}

func TestDownload(t *testing.T) {
	data := make([]byte, 10*PieceBytes)
	const stall = 300 * time.Millisecond
	serve := func(h http.HandlerFunc) string {
		s := httptest.NewUnstartedServer(h)
		s.Config.WriteTimeout = stall
		s.Start()
		t.Cleanup(s.Close)
		return s.URL
	}

	t.Run("slow but steady", func(t *testing.T) {
		url := serve(func(w http.ResponseWriter, r *http.Request) {
			for i := 0; i < 10; i++ { // takes 1 s in all, over three times the limit
				time.Sleep(stall / 3)
				writeSlowly(w, data[i*PieceBytes:(i+1)*PieceBytes])
				w.(http.Flusher).Flush()
			}
		})
		if _, err := fetchURL(url, cidOf(data), stall); err != nil {
			t.Error(err)
		}
	})
	t.Run("stalled", func(t *testing.T) {
		url := serve(func(w http.ResponseWriter, r *http.Request) {
			writeSlowly(w, data[:PieceBytes])
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		})
		start := time.Now()
		if _, err := fetchURL(url, cidOf(data), stall); err == nil || time.Since(start) > 5*stall {
			t.Errorf("err %v after %v", err, time.Since(start))
		}
	})
	t.Run("wrong content", func(t *testing.T) {
		url := serve(func(w http.ResponseWriter, r *http.Request) { writeSlowly(w, data) })
		if _, err := fetchURL(url, cidOf([]byte("other")), stall); err == nil {
			t.Error("accepted")
		}
	})
}

// On a slow line the other end can take longer than yamux's own 10 seconds.
func TestSlowLineKeepsConnection(t *testing.T) {
	t.Parallel()
	near, far := net.Pipe() // holds nothing: a write waits until the other end reads
	conn, err := patientMuxer().NewConn(near, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go func() {
		if stream, err := conn.OpenStream(context.Background()); err == nil {
			stream.Write([]byte("block"))
		}
	}()
	time.Sleep(12 * time.Second)
	if conn.IsClosed() {
		t.Fatal("cut")
	}
	other, err := patientMuxer().NewConn(far, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	stream, err := other.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 5)
	if _, err := io.ReadFull(stream, got); err != nil || string(got) != "block" {
		t.Errorf("got %q, %v", got, err)
	}
}
