package main

import (
	"crypto/rand"
	"io"
	"os"
	"syscall"
)

// Small, because everything that is written to a VM's disk also goes into its copies.
const diskTestBytes = 256 * mib

type diskResult struct {
	Seen        int64 `json:"diskBytes"`
	Tested      int64 `json:"diskTestedBytes"`
	WriteMillis int64 `json:"diskWriteMilliseconds"`
	ReadMillis  int64 `json:"diskReadMilliseconds"`
}

// testDisk writes a file and reads it back. Without enough room it only reports the size.
func testDisk(dir string, clock func() (int64, error)) (r diskResult, err error) {
	var fs syscall.Statfs_t
	if err := syscall.Statfs("/", &fs); err == nil {
		r.Seen = int64(fs.Blocks) * int64(fs.Bsize)
	}
	if err := syscall.Statfs(dir, &fs); err != nil || int64(fs.Bavail)*int64(fs.Bsize) < 4*diskTestBytes {
		return r, nil
	}
	file, err := os.CreateTemp(dir, "decloud-check-")
	if err != nil {
		return r, nil
	}
	defer os.Remove(file.Name())
	defer file.Close()

	data := make([]byte, chunk)
	rand.Read(data)
	started, err := clock()
	if err != nil {
		return r, err
	}
	for i := range diskTestBytes / chunk {
		data[i%len(data)]++ // no two parts are the same
		if _, err := file.Write(data); err != nil {
			return r, nil
		}
	}
	if file.Sync() != nil {
		return r, nil
	}
	written, err := clock()
	if err != nil {
		return r, err
	}

	// Out of the VM's memory, so that it is read from the disk.
	const dontNeed = 4 // POSIX_FADV_DONTNEED
	syscall.Syscall6(syscall.SYS_FADVISE64, file.Fd(), 0, 0, dontNeed, 0, 0)
	file.Seek(0, io.SeekStart)
	if n, err := io.CopyBuffer(struct{ io.Writer }{io.Discard}, struct{ io.Reader }{file}, data); err != nil || n != diskTestBytes {
		return r, nil
	}
	read, err := clock()
	r.Tested, r.WriteMillis, r.ReadMillis = diskTestBytes, written-started, read-written
	return r, err
}
