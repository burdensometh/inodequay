package lanes

import (
	"context"
	"fmt"
	"slices"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

type DiskPartition struct {
	Partition      string           `json:"partition"`
	Recovery       receipt.Recovery `json:"receipt_file"`
	State          receipt.State    `json:"receipt"`
	Path           spool.PathState  `json:"live_path"`
	PathAttached   bool             `json:"path_attached"`
	Unpublished    []spool.PinInfo  `json:"unpublished"`
	Generations    []DiskGeneration `json:"generations"`
	SamplesChecked uint64           `json:"samples_checked"`
	Complete       bool             `json:"complete"`
	Error          string           `json:"error,omitempty"`
}

type DiskGeneration struct {
	Number         uint64           `json:"number"`
	Identity       receipt.Identity `json:"identity"`
	Through        uint64           `json:"through"`
	ConfirmedBytes int64            `json:"confirmed_bytes"`
	ObservedBytes  int64            `json:"observed_bytes"`
	TailBytes      int64            `json:"tail_bytes"`
	Verified       uint64           `json:"verified"`
	Retired        bool             `json:"retired"`
	Error          string           `json:"error,omitempty"`
}

func InspectRoot(ctx context.Context, dir string, names []string) ([]DiskPartition, error) {
	root, err := spool.OpenInspection(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	names, err = inspectNames(root, names)
	if err != nil {
		return nil, err
	}
	out := make([]DiskPartition, 0, len(names))
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		item := DiskPartition{Partition: name, Generations: []DiskGeneration{}, Unpublished: []spool.PinInfo{}}
		p, err := root.Existing(name)
		if err == nil {
			err = inspectPartition(ctx, p, &item)
		}
		if err != nil {
			item.Error = err.Error()
		}
		out = append(out, item)
	}
	return out, nil
}

func inspectNames(root *spool.Root, requested []string) ([]string, error) {
	if len(requested) == 0 {
		names, err := root.ExistingNames()
		if err != nil {
			return nil, err
		}
		requested = names
	}
	if len(requested) == 0 {
		return nil, fmt.Errorf("no receipt partitions found")
	}
	if len(requested) > MaxPartitions {
		return nil, fmt.Errorf("inspection accepts at most %d partitions", MaxPartitions)
	}
	names := slices.Clone(requested)
	slices.Sort(names)
	for i, name := range names {
		if !spool.NameOK(name) || i > 0 && names[i-1] == name {
			return nil, fmt.Errorf("invalid or repeated partition %q", name)
		}
	}
	return names, nil
}

func inspectPartition(ctx context.Context, p spool.Partition, out *DiskPartition) error {
	ledger, err := receipt.OpenReadOnly(p.Ledger)
	if err != nil {
		return err
	}
	defer ledger.Close()
	out.State = ledger.State()
	out.Recovery = ledger.Recovery()
	out.Path, err = p.InspectLive()
	if err != nil {
		return err
	}
	out.PathAttached = out.Path.Kind == "regular" && out.Path.Identity == out.State.Generation.Identity
	out.Unpublished, err = p.PinsAfter(out.State.Generation.Number)
	if err != nil {
		return err
	}
	bounds, err := ledger.Generations(1, receipt.MaxGenerations)
	if err != nil {
		return err
	}
	for i, b := range bounds {
		if err := ctx.Err(); err != nil {
			return err
		}
		active := i == len(bounds)-1
		report := inspectGeneration(p, ledger, b, active)
		out.SamplesChecked += report.Verified
		out.Generations = append(out.Generations, report)
	}
	for _, g := range out.Generations {
		if g.Error != "" {
			return fmt.Errorf("generation %d: %s", g.Number, g.Error)
		}
	}
	out.Complete = true
	return nil
}

func inspectGeneration(p spool.Partition, ledger *receipt.Ledger, bounds receipt.Bounds, active bool) DiskGeneration {
	out := DiskGeneration{
		Number: bounds.Generation.Number, Identity: bounds.Generation.Identity,
		Through: bounds.Through, ConfirmedBytes: bounds.Offset, Retired: bounds.Retired,
	}
	if bounds.Retired {
		// A retired generation may already have lost its object. Its existence
		// is proven by the durable receipt, not by a surviving link.
		return out
	}
	f, err := p.OpenGeneration(bounds.Generation, false)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	out.ObservedBytes, err = f.Stat()
	f.Close()
	if err != nil {
		out.Error = err.Error()
		return out
	}
	out.TailBytes = max(0, out.ObservedBytes-bounds.Offset)
	out.Verified, err = checkObject(p, ledger, bounds, active)
	if err != nil {
		out.Error = err.Error()
	}
	return out
}
