package observe

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
)

type metric struct {
	name  string
	help  string
	kind  string
	value func(Partition) uint64
}

var metrics = []metric{
	{"queue_depth", "Work items waiting for the partition writer.", "gauge", func(p Partition) uint64 { return uint64(p.QueueDepth) }},
	{"queue_capacity", "Capacity of the partition waiting queue.", "gauge", func(p Partition) uint64 { return uint64(p.QueueCapacity) }},
	{"published_generation", "Latest durable output generation.", "gauge", func(p Partition) uint64 { return p.Receipt.Generation.Number }},
	{"installed_generation", "Output generation currently installed by the writer.", "gauge", func(p Partition) uint64 { return p.Installed.Number }},
	{"confirmed_through", "Highest durably confirmed sample sequence.", "gauge", func(p Partition) uint64 { return p.Receipt.Through }},
	{"committed_extent_bytes", "Confirmed extent in the active generation.", "gauge", func(p Partition) uint64 { return uint64(p.Receipt.Offset) }},
	{"barrier_held", "Whether a maintenance hold is armed.", "gauge", func(p Partition) uint64 { return bit(p.Gate.Held) }},
	{"barrier_waiting", "Whether a write has reached the armed maintenance hold.", "gauge", func(p Partition) uint64 { return bit(p.Gate.Held && p.Gate.Arrived) }},
	{"path_attached", "Whether the live path points to the installed output inode.", "gauge", func(p Partition) uint64 { return bit(p.Relationship == "attached") }},
	{"write_faulted", "Whether a storage error has frozen writes.", "gauge", func(p Partition) uint64 { return bit(p.Fault != "") }},
	{"accepting", "Whether the partition accepts new samples.", "gauge", func(p Partition) uint64 { return bit(p.Accepting) }},
	{"batches_accepted_total", "Sample jobs admitted into the queue.", "counter", func(p Partition) uint64 { return p.Counters.Accepted }},
	{"queue_rejected_total", "Jobs rejected by the bounded queue.", "counter", func(p Partition) uint64 { return p.Counters.QueueRejected }},
	{"batches_committed_total", "Batches committed since process start.", "counter", func(p Partition) uint64 { return p.Counters.CommittedBatches }},
	{"samples_committed_total", "Samples committed since process start.", "counter", func(p Partition) uint64 { return p.Counters.CommittedSamples }},
	{"batches_repeated_total", "Exact duplicate batches answered from receipts.", "counter", func(p Partition) uint64 { return p.Counters.DuplicateBatches }},
	{"batches_failed_total", "Admitted batches that returned an error.", "counter", func(p Partition) uint64 { return p.Counters.FailedBatches }},
	{"data_barriers_total", "Data sync attempts since process start.", "counter", func(p Partition) uint64 { return p.Counters.DataSyncs }},
	{"receipt_commits_total", "Successful batch receipt syncs since process start.", "counter", func(p Partition) uint64 { return p.Counters.ReceiptCommits }},
	{"rotations_total", "Output generations published since process start.", "counter", func(p Partition) uint64 { return p.Counters.Rotations }},
	{"handoffs_adopted_total", "Detached live paths adopted in-process since process start.", "counter", func(p Partition) uint64 { return p.Counters.Handoffs }},
	{"handoff_refusals_total", "Detached live paths the daemon declined to adopt.", "counter", func(p Partition) uint64 { return p.Counters.HandoffRefusals }},
	{"committed_bytes_total", "Data bytes confirmed since process start.", "counter", func(p Partition) uint64 { return p.Counters.BytesCommitted }},
	{"data_sync_last_nanoseconds", "Duration of the most recent data sync.", "gauge", func(p Partition) uint64 { return p.Counters.LastDataSyncNS }},
	{"data_sync_max_nanoseconds", "Maximum observed data sync duration.", "gauge", func(p Partition) uint64 { return p.Counters.MaxDataSyncNS }},
}

func bit(value bool) uint64 {
	if value {
		return 1
	}
	return 0
}

func (s *Service) WriteMetrics(w io.Writer) error {
	out := bufio.NewWriter(w)
	view := s.Status()
	if _, err := fmt.Fprintf(out, "# TYPE inodequay_process_pid gauge\ninodequay_process_pid %d\n", view.Process.PID); err != nil {
		return err
	}
	for _, spec := range metrics {
		name := "inodequay_" + spec.name
		if _, err := fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s %s\n", name, spec.help, name, spec.kind); err != nil {
			return err
		}
		for _, partition := range view.Partitions {
			if _, err := fmt.Fprintf(out, "%s{partition=%s} %d\n", name, strconv.Quote(partition.Partition), spec.value(partition)); err != nil {
				return err
			}
		}
	}
	return out.Flush()
}
