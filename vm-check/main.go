// vm-check tests from inside a VM whether it gets the processor, memory and disk it was rented
// with, and tells DeCloud's server, which shows it on the VM's page. The server gives out the
// calculation and holds the clock: the VM's own clock belongs to the node's owner.
//
//	vm-check <server> <code>
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

type step struct {
	Starts        [][]byte        `json:"starts"`
	Pieces        int             `json:"pieces"`
	StepsPerPiece int             `json:"stepsPerPiece"`
	FirstStep     uint64          `json:"firstStep"`
	Result        json.RawMessage `json:"result"`
}

type server struct {
	address string
	client  http.Client
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: vm-check <server> <code>   (copy the whole line from the VM's page)")
		os.Exit(2)
	}
	s := &server{address: strings.TrimRight(os.Args[1], "/") + "/api/vm-check/" + os.Args[2], client: http.Client{Timeout: time.Minute}}
	if err := check(s); err != nil {
		fmt.Fprintln(os.Stderr, "The check stopped:", err)
		os.Exit(1)
	}
}

func check(s *server) error {
	fmt.Println("Checking the processor. This takes about half a minute...")
	var now step
	if err := s.ask("start", struct{}{}, &now); err != nil {
		return err
	}
	for now.Result == nil {
		states := workAll(now.Starts, now.Pieces, now.StepsPerPiece, now.FirstStep)
		// This small message stops the server's clock, so the answers don't count as work on a slow line.
		if err := s.ask("processor-done", map[string]any{"fingerprint": fingerprint(states)}, nil); err != nil {
			return err
		}
		now = step{}
		if err := s.ask("processor", map[string]any{"states": states}, &now); err != nil {
			return err
		}
	}

	fmt.Println("Checking the memory...")
	memory, err := testMemory(s.clock)
	if err != nil {
		return err
	}
	fmt.Println("Checking the disk...")
	disk, err := testDisk("/var/tmp", s.clock)
	if err != nil {
		return err
	}
	if err := s.ask("result", struct {
		memoryResult
		diskResult
	}{memory, disk}, nil); err != nil {
		return err
	}
	fmt.Println("Done. The result is on the VM's page.")
	return nil
}

// clock is the server's, in milliseconds.
func (s *server) clock() (ms int64, err error) {
	err = s.ask("clock", struct{}{}, &ms)
	return ms, err
}

func (s *server) ask(what string, body, answer any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	response, err := s.client.Post(s.address+"/"+what, "application/json", bytes.NewReader(data))
	if err != nil {
		return errors.New("DeCloud's server can't be reached from this VM")
	}
	defer response.Body.Close()
	text, err := io.ReadAll(response.Body)
	switch {
	case response.StatusCode == http.StatusNotFound:
		return errors.New("this line was already used or is too old. Get a new one on the VM's page")
	case response.StatusCode != http.StatusOK || err != nil:
		return fmt.Errorf("DeCloud's server refused (%d)", response.StatusCode)
	case answer == nil:
		return nil
	}
	return json.Unmarshal(text, answer)
}
