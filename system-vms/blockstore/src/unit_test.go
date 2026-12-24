package main

import (
	"fmt"
	"io"
	"log"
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
	connsPerAddress = 100
	guestListPause = 300 * time.Millisecond
	if os.Getenv("BLOCKSTORE_TEST_LOG") == "" {
		log.SetOutput(io.Discard)
	}
	os.Exit(m.Run())
}

func cidOf(data []byte) cid.Cid {
	hash, _ := multihash.Sum(data, multihash.SHA2_256, -1)
	return cid.NewCidV1(cid.Raw, hash)
}

// Every store decides alone. Together they must keep each block exactly as often as asked.
func TestEveryBlockHasExactlyItsKeepers(t *testing.T) {
	for _, tc := range []struct{ stores, copies, full, want int }{
		{1, 1, 0, 1}, {2, 1, 0, 1}, {3, 2, 0, 2}, {10, 1, 0, 1}, {10, 3, 0, 3}, {50, 3, 0, 3},
		{2, 3, 0, 2},  // fewer stores than copies: all of them
		{10, 3, 4, 3}, // full stores are passed over
		{3, 0, 0, 1},  // copies not known yet
	} {
		t.Run(fmt.Sprintf("%+v", tc), func(t *testing.T) {
			host := store{id: "host", key: storeKey("host")}
			all := []store{host}
			for i := 0; i < tc.stores; i++ {
				id := fmt.Sprint("store-", i)
				all = append(all, store{id: id, key: storeKey(id), full: i < tc.full})
			}
			for b := 0; b < 500; b++ {
				c := cidOf([]byte(fmt.Sprint("block-", b)))
				keepers := 0
				for i, s := range all {
					others := slices.Delete(slices.Clone(all), i, i+1)
					if s.id != "host" && !s.full && isKeeper(s.key, others, "host", c, tc.copies) {
						keepers++
					}
				}
				if keepers != tc.want {
					t.Fatalf("block %d: %d keepers, want %d", b, keepers, tc.want)
				}
			}
		})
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
			}
			current, older := h.blocks()
			slices.Sort(current)
			slices.Sort(older)
			if !slices.Equal(current, tc.current) || !slices.Equal(older, tc.older) || h.complete() != tc.complete {
				t.Errorf("current %v, older %v, complete %v", current, older, h.complete())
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
