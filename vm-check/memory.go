package main

import (
	"bufio"
	"fmt"
	"math/rand/v2"
	"os"
	"sync/atomic"
	"syscall"
	"unsafe"
)

const (
	mib   = 1 << 20
	chunk = 4 * mib
)

// memInfo reads a line of /proc/meminfo, in bytes.
func memInfo(name string) int64 {
	file, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0
	}
	defer file.Close()
	for lines := bufio.NewScanner(file); lines.Scan(); {
		var kib int64
		if n, _ := fmt.Sscanf(lines.Text(), name+": %d kB", &kib); n == 1 {
			return kib * 1024
		}
	}
	return 0
}

// toFill leaves the VM's programs room: a tenth of the memory, at least 256 MB.
func toFill(total, available int64) int64 {
	return max(0, (available-max(256*mib, total/10))/chunk*chunk)
}

// numbers fills or checks one chunk. They are random, so the host can neither pack them
// smaller nor keep equal pages once.
func numbers(words []uint64, seed uint64, i int, check bool) bool {
	source := rand.NewPCG(seed, uint64(i))
	for w := range words {
		n := source.Uint64()
		if !check {
			words[w] = n
		} else if words[w] != n {
			return false
		}
	}
	return true
}

type memoryResult struct {
	Seen      int64 `json:"memoryBytes"`
	Tested    int64 `json:"memoryTestedBytes"`
	Millis    int64 `json:"memoryReadMilliseconds"`
	Different bool  `json:"memoryDifferent"`
}

// testMemory fills the free memory, then reads all of it back. Memory that the host doesn't
// really have must come back from its disk then, which is many times slower.
func testMemory(clock func() (int64, error)) (r memoryResult, err error) {
	r.Seen = memInfo("MemTotal")
	size := toFill(r.Seen, memInfo("MemAvailable"))
	if size == 0 {
		return r, nil
	}
	// Outside of Go's own memory, to give it back to the VM at once.
	area, err := syscall.Mmap(-1, 0, int(size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		return r, nil // the VM allows less than it says is free: not tested, no reason to fail
	}
	defer syscall.Munmap(area)
	words := unsafe.Slice((*uint64)(unsafe.Pointer(&area[0])), size/8)
	part := func(i int) []uint64 { return words[i*chunk/8 : (i+1)*chunk/8] }
	seed, chunks := rand.Uint64(), int(size/chunk)

	onAll(chunks, func(i int) { numbers(part(i), seed, i, false) })
	before, err := clock()
	if err != nil {
		return r, err
	}
	var different atomic.Bool
	onAll(chunks, func(i int) {
		if !numbers(part(i), seed, i, true) {
			different.Store(true)
		}
	})
	after, err := clock()
	r.Tested, r.Millis, r.Different = size, after-before, different.Load()
	return r, err
}
