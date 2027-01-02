package main

import (
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
)

// The calculation of the processor test. DeCloud's server repeats parts of it, so it must be
// exactly the one in DeCloud.Shared/ProcessorWork.cs, which also says why it looks like this.

const (
	stateBytes = 32
	prime      = 1<<61 - 1
)

// next is x*x + step, modulo 2^61-1.
func next(x, step uint64) uint64 {
	high, low := bits.Mul64(x, x)
	sum := (low & prime) + (high<<3 | low>>61) + step
	return (sum & prime) + (sum >> 61)
}

func runPiece(before, after []byte, piece, steps int, firstStep uint64) {
	a := binary.LittleEndian.Uint64(before) & prime
	b := binary.LittleEndian.Uint64(before[8:]) & prime
	c := binary.LittleEndian.Uint64(before[16:]) & prime
	d := binary.LittleEndian.Uint64(before[24:]) & prime
	step := firstStep + uint64(piece)*uint64(steps)
	for end := step + uint64(steps); step < end; step++ {
		a, b, c, d = next(a, step), next(b, step), next(c, step), next(d, step)
	}
	binary.LittleEndian.PutUint64(after, a)
	binary.LittleEndian.PutUint64(after[8:], b)
	binary.LittleEndian.PutUint64(after[16:], c)
	binary.LittleEndian.PutUint64(after[24:], d)
}

// run does all pieces of the work of one start: what each of them ends with, one after the other.
func run(start []byte, pieces, steps int, firstStep uint64) []byte {
	states := make([]byte, pieces*stateBytes)
	before := start
	for i := 0; i < pieces; i++ {
		after := states[i*stateBytes : (i+1)*stateBytes]
		runPiece(before, after, i, steps, firstStep)
		before = after
	}
	return states
}

// fingerprint stands for these answers, see ProcessorWork.Fingerprint.
func fingerprint(states [][]byte) []byte {
	hash := sha256.New()
	for _, state := range states {
		hash.Write(state)
	}
	return hash.Sum(nil)
}

// workAll uses every processor of the VM. Each takes the next start when it is done with one.
func workAll(starts [][]byte, pieces, steps int, firstStep uint64) [][]byte {
	states := make([][]byte, len(starts))
	onAll(len(starts), func(i int) { states[i] = run(starts[i], pieces, steps, firstStep) })
	return states
}

// onAll does n jobs on all processors.
func onAll(n int, job func(i int)) {
	var taken atomic.Int64
	var wait sync.WaitGroup
	for range min(runtime.NumCPU(), n) {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for i := taken.Add(1) - 1; i < int64(n); i = taken.Add(1) - 1 {
				job(int(i))
			}
		}()
	}
	wait.Wait()
}
