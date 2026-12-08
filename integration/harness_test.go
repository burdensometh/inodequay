package integration

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"
)

var binary string

func TestMain(m *testing.M) {
	if existing := os.Getenv("INODEQUAY_BIN"); existing != "" {
		var err error
		binary, err = filepath.Abs(existing)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		os.Exit(m.Run())
	}
	home, err := os.MkdirTemp("", "inodequay-integration-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	binary = filepath.Join(home, "inodequay")
	build := exec.Command("go", "build", "-o", binary, "../cmd/inodequay")
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.RemoveAll(home)
		os.Exit(2)
	}
	status := m.Run()
	os.RemoveAll(home)
	os.Exit(status)
}

type live struct {
	process *exec.Cmd
	exit    chan error
	stdout  string
	stderr  string
	url     string
	pid     int
	run     string
	client  *http.Client
}

func start(t *testing.T, root string, extras ...string) *live {
	t.Helper()
	log := t.TempDir()
	x := &live{
		stdout: filepath.Join(log, "stdout"), stderr: filepath.Join(log, "stderr"),
		exit: make(chan error, 1), client: &http.Client{Timeout: 11 * time.Second},
	}
	out, err := os.Create(x.stdout)
	must(t, err)
	in, err := os.Create(x.stderr)
	if err != nil {
		out.Close()
		t.Fatal(err)
	}
	args := []string{"serve", "-listen", "127.0.0.1:0", "-data", root, "-partitions", "north,south"}
	x.process = exec.Command(binary, append(args, extras...)...)
	x.process.Stdout, x.process.Stderr = out, in
	err = x.process.Start()
	out.Close()
	in.Close()
	must(t, err)
	go func() { x.exit <- x.process.Wait(); close(x.exit) }()
	t.Cleanup(func() {
		_ = x.process.Process.Kill()
		<-x.exit
		if t.Failed() {
			output, _ := os.ReadFile(x.stdout)
			errors, _ := os.ReadFile(x.stderr)
			t.Logf("service stdout: %s\nservice stderr: %s", output, errors)
		}
	})
	eventually(t, "daemon announces loopback port", func() bool {
		select {
		case err := <-x.exit:
			t.Fatalf("daemon stopped before listening: %v", err)
		default:
		}
		data, err := os.ReadFile(x.stdout)
		if err != nil {
			return false
		}
		var opening struct {
			Event   string
			Address string
			Process struct {
				PID int
				Run string
			}
		}
		if err := json.Unmarshal(data, &opening); err != nil {
			return false
		}
		if opening.Event != "listening" || opening.Process.PID != x.process.Process.Pid {
			t.Fatalf("unbound startup event: %s", data)
		}
		x.pid = opening.Process.PID
		x.run = opening.Process.Run
		x.url = "http://" + opening.Address
		return true
	})
	return x
}

func (l *live) halt(t *testing.T, crash bool) {
	t.Helper()
	if crash {
		must(t, l.process.Process.Kill())
	} else {
		must(t, l.process.Process.Signal(syscall.SIGTERM))
	}
	select {
	case err := <-l.exit:
		if crash {
			if err == nil {
				t.Fatal("expected signal exit")
			}
		} else {
			must(t, err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("process did not stop")
	}
}

type reply struct {
	code   int
	body   []byte
	header http.Header
	err    error
}

func (l *live) call(method, path string, data any) reply {
	var body io.Reader
	if data != nil {
		serialized, err := json.Marshal(data)
		if err != nil {
			return reply{err: err}
		}
		body = bytes.NewReader(serialized)
	}
	request, err := http.NewRequest(method, l.url+path, body)
	if err != nil {
		return reply{err: err}
	}
	if data != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := l.client.Do(request)
	if err != nil {
		return reply{err: err}
	}
	defer response.Body.Close()
	dataBytes, err := io.ReadAll(response.Body)
	return reply{response.StatusCode, dataBytes, response.Header, err}
}

func (r reply) require(t *testing.T, status int, output any) {
	t.Helper()
	must(t, r.err)
	if r.code != status {
		t.Fatalf("HTTP %d, want %d: %s", r.code, status, r.body)
	}
	if output != nil {
		must(t, json.Unmarshal(r.body, output))
	}
}

const north = "/v1/partitions/north"
const south = "/v1/partitions/south"

type inode struct {
	Device uint64
	Inode  uint64
}

type branch struct {
	Number    uint64
	Identity  inode
	RequestID string `json:"request_id"`
}

type laneView struct {
	Process struct {
		PID int
		Run string
	}
	Relationship string
	Live         struct {
		Identity inode
		Size     int64
	} `json:"live_path"`
	Installed branch
	Receipt   struct {
		Generation branch
		Through    uint64
		Offset     int64
	}
	Handoff struct {
		State          string
		Reason         string
		FromGeneration uint64 `json:"from_generation"`
		FromIdentity   inode  `json:"from_identity"`
		FromThrough    uint64 `json:"from_through"`
		ToGeneration   uint64 `json:"to_generation"`
		ToIdentity     inode  `json:"to_identity"`
		Verified       uint64
	}
	Gate struct {
		ID            uint64
		Held, Arrived bool
	}
	Counters struct {
		DataSyncs       uint64 `json:"data_syncs"`
		Handoffs        uint64 `json:"handoffs"`
		HandoffRefusals uint64 `json:"handoff_refusals"`
	}
	QueueDepth int `json:"queue_depth"`
	Phase      struct {
		Name     string
		Sequence uint64
	}
	Startup struct {
		DataTailBytes int64 `json:"data_tail_bytes"`
	}
}

func (l *live) inspect(t *testing.T, path string) laneView {
	t.Helper()
	var got laneView
	l.call("GET", path, nil).require(t, 200, &got)
	expect(t, got.Process.PID, l.pid)
	expect(t, got.Process.Run, l.run)
	return got
}

type opView struct {
	ID      string
	Status  string
	Problem struct{ Code string }
	Changed bool
	Receipt struct {
		Through    uint64
		Generation branch
	}
	Drain []struct {
		Partition string
		Barrier   *struct {
			Receipt struct{ Through uint64 }
		}
		Problem *struct{ Code string }
	}
}

func (l *live) operation(t *testing.T, id string) opView {
	t.Helper()
	var op opView
	eventually(t, "control operation completes", func() bool {
		r := l.call("GET", "/v1/operations/"+id+"?wait_ms=100", nil)
		if r.code == 202 {
			return false
		}
		r.require(t, 200, &op)
		return op.Status != "pending"
	})
	return op
}

func payload(seqs ...uint64) any {
	rows := make([]map[string]any, 0, len(seqs))
	for _, sequence := range seqs {
		rows = append(rows, map[string]any{"sequence": sequence, "source": "synth", "metric": "temperature", "at": "2026-01-02T03:04:05Z", "value": sequence * 11})
	}
	return map[string]any{"samples": rows}
}

func sampleSeq(t *testing.T, path string) []uint64 {
	t.Helper()
	f, err := os.Open(path)
	must(t, err)
	defer f.Close()
	rows := make([]uint64, 0)
	reader := bufio.NewScanner(f)
	reader.Buffer(make([]byte, 4096), 64<<10)
	for reader.Scan() {
		var row struct{ Sequence uint64 }
		must(t, json.Unmarshal(reader.Bytes(), &row))
		rows = append(rows, row.Sequence)
	}
	must(t, reader.Err())
	return rows
}

func fileInode(t *testing.T, path string) inode {
	t.Helper()
	info, err := os.Stat(path)
	must(t, err)
	raw := info.Sys().(*syscall.Stat_t)
	return inode{Device: uint64(raw.Dev), Inode: uint64(raw.Ino)}
}

func eventually(t *testing.T, label string, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(7 * time.Second)
	for {
		if predicate() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("deadline: %s", label)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func expect[T any](t *testing.T, shown, wanted T) {
	t.Helper()
	if !reflect.DeepEqual(shown, wanted) {
		t.Fatalf("got %#v, want %#v", shown, wanted)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
