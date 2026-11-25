package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestRecoverRealUnconfirmedTail(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	path := filepath.Join(root, "live", "north.log")
	old := filepath.Join(root, "north-retired.log")
	must(t, os.Rename(path, old))
	must(t, os.WriteFile(path, nil, 0o600))
	var op opView
	s.call("POST", north+"/rotate", map[string]any{"expected_generation": 1}).require(t, 202, &op)
	op = s.operation(t, op.ID)
	expect(t, op.Status, "succeeded")
	s.call("POST", north+"/samples", payload(2)).require(t, 201, nil)
	s.call("POST", south+"/samples", payload(1, 2)).require(t, 201, nil)
	before := s.inspect(t, north)
	s.call("POST", north+"/barrier/hold", nil).require(t, 200, nil)
	pending := make(chan reply, 1)
	go func() { pending <- s.call("POST", north+"/samples", payload(3)) }()
	eventually(t, "unconfirmed bytes written to generation 2", func() bool {
		p := s.inspect(t, north)
		return p.Gate.Held && p.Gate.Arrived && p.Receipt.Through == 2
	})
	expect(t, sampleSeq(t, path), []uint64{2, 3})
	s.halt(t, true)
	if got := <-pending; got.err == nil {
		t.Fatalf("in-flight write unexpectedly produced a response: %s", got.body)
	}
	untrimmed, err := os.ReadFile(path)
	must(t, err)
	inspect := exec.Command(binary, "inspect", "-data", root)
	report, err := inspect.Output()
	must(t, err)
	var disk struct {
		Complete   bool
		Partitions []struct {
			Partition   string
			Generations []struct {
				TailBytes int64 `json:"tail_bytes"`
			}
		}
	}
	must(t, json.Unmarshal(report, &disk))
	expect(t, disk.Complete, true)
	expect(t, disk.Partitions[0].Partition, "north")
	if disk.Partitions[0].Generations[1].TailBytes <= 0 {
		t.Fatalf("inspection missed staged bytes: %s", report)
	}
	afterInspect, err := os.ReadFile(path)
	must(t, err)
	expect(t, bytes.Equal(afterInspect, untrimmed), true)

	other := start(t, root)
	if s.run == other.run {
		t.Fatal("expected a fresh process epoch")
	}
	reopened := other.inspect(t, north)
	expect(t, reopened.Receipt.Through, uint64(2))
	expect(t, reopened.Receipt.Generation.Identity, before.Receipt.Generation.Identity)
	if reopened.Startup.DataTailBytes <= 0 {
		t.Fatal("reopen did not report staging tail")
	}
	expect(t, other.inspect(t, south).Receipt.Through, uint64(2))
	expect(t, sampleSeq(t, path), []uint64{2})
	expect(t, sampleSeq(t, old), []uint64{1})
	other.call("GET", north+"/handoffs/"+op.ID, nil).require(t, 200, nil)
	other.call("POST", north+"/samples", payload(2)).require(t, 200, nil)
	other.call("POST", north+"/samples", payload(3)).require(t, 201, nil)
	expect(t, sampleSeq(t, path), []uint64{2, 3})
	t.Logf("crash run=%s reopened run=%s acknowledged=[1 2] tail=%d retry=[3]", s.run, other.run, reopened.Startup.DataTailBytes)
}

func TestCorruptConfirmedDataStopsStartup(t *testing.T) {
	root := t.TempDir()
	s := start(t, root)
	s.call("POST", north+"/samples", payload(1)).require(t, 201, nil)
	s.halt(t, false)
	path := filepath.Join(root, "live", "north.log")
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	must(t, err)
	_, err = f.WriteAt([]byte{'X'}, 0)
	must(t, err)
	must(t, f.Close())
	before, err := os.ReadFile(path)
	must(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	probe := exec.CommandContext(ctx, binary, "serve", "-listen", "127.0.0.1:0", "-data", root)
	output, err := probe.CombinedOutput()
	if err == nil || !bytes.Contains(output, []byte("checksum mismatch")) {
		t.Fatalf("expected confirmed corruption error; err=%v output=%s", err, output)
	}
	after, err := os.ReadFile(path)
	must(t, err)
	expect(t, bytes.Equal(before, after), true)
}
