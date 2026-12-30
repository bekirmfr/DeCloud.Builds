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
	const want = "111be2a63f11e8132de7b33fb460ea0d22a314302bcbb10106adb7d55352b90aa7d74ae09bfcfc010c318103cc177a1635b1985f684d09007cd1092df1384a0a21dfceead24e8808dda8bbfd2bdff70ffe8c7583e8b682093b79c9e04a7b8a17"
	for i, got := range workAll([][]byte{start, start, start}, 3, 1000) {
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
		runPiece(start, after, 1, 1_000_000)
	}
	b.ReportMetric(4*float64(b.N)/time.Since(started).Seconds(), "Msteps/s")
}
