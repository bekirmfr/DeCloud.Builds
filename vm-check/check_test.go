package main

import (
	"encoding/hex"
	"testing"
	"time"
)

// What DeCloud.Shared/ProcessorWork.cs gives for the same start.
func TestSameCalculationAsTheServer(t *testing.T) {
	start := make([]byte, stateBytes)
	for i := range start {
		start[i] = byte((i + 1) * 7)
	}
	const want = "61a5873e72d4e607eda7494be19d9c151cea3fa0b6ac02001ca9165f35748a0a8d8bcf74ca14a01fd6277fa0befe73125ebe719a5e22d614d7f6c809dc2a210370429a0461c5751700017e35525ebe12310a52615ebd630468ad07dd64bc551d"
	const wantFingerprint = "3b40e11d99850c4e193668de6ec1f4e163af07be68682659e0cf6e1cbc14e9f1"
	states := workAll([][]byte{start, start, start}, 3, 1000, 1<<53-5)
	if got := hex.EncodeToString(fingerprint(states)); got != wantFingerprint {
		t.Errorf("got fingerprint %s, want %s", got, wantFingerprint)
	}
	for i, got := range states {
		if hex.EncodeToString(got) != want {
			t.Errorf("start %d: got %x, want %s", i, got, want)
		}
	}
}

func TestLeavesRoomForThePrograms(t *testing.T) {
	const gib = 1024 * mib
	for _, c := range []struct{ total, available, want int64 }{
		{4 * gib, 3 * gib, 3*gib - 412*mib}, // a tenth stays, in whole chunks
		{gib, 700 * mib, 444 * mib},         // at least 256 MB
		{gib, 200 * mib, 0},
	} {
		if got := toFill(c.total, c.available); got != c.want {
			t.Errorf("%d of %d MB free: got %d, want %d MB", c.available/mib, c.total/mib, got/mib, c.want/mib)
		}
	}
}

func TestNoticesDifferentMemory(t *testing.T) {
	words := make([]uint64, chunk/8)
	numbers(words, 1, 2, false)
	if !numbers(words, 1, 2, true) {
		t.Error("the same numbers were not recognised")
	}
	words[1000]++
	if numbers(words, 1, 2, true) {
		t.Error("a changed number was not noticed")
	}
}

func TestDisk(t *testing.T) {
	var ms int64
	r, err := testDisk(t.TempDir(), func() (int64, error) { ms += 1000; return ms, nil })
	if err != nil || r.Seen == 0 || r.Tested != diskTestBytes || r.WriteMillis != 1000 || r.ReadMillis != 1000 {
		t.Errorf("got %+v, %v", r, err)
	}
}

func BenchmarkSteps(b *testing.B) {
	start, after := make([]byte, stateBytes), make([]byte, stateBytes)
	started := time.Now()
	for range b.N {
		runPiece(start, after, 1, 1_000_000, 0)
	}
	b.ReportMetric(4*float64(b.N)/time.Since(started).Seconds(), "Msteps/s")
}
