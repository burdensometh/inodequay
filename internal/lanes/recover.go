package lanes

import (
	"fmt"
	"time"

	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

func restore(paths spool.Partition, ledger *receipt.Ledger) (*spool.Object, Startup, error) {
	startup := Startup{Receipt: ledger.Recovery()}
	state := ledger.State()
	generations, err := ledger.Generations(1, receipt.MaxGenerations)
	if err != nil {
		return nil, startup, err
	}
	for i, b := range generations {
		if b.Retired {
			// A retired object may already be gone. Finishing the release is
			// idempotent, and a request may have raced the release; there is
			// nothing left to verify.
			continue
		}
		active := i == len(generations)-1
		checked, err := checkObject(paths, ledger, b, active)
		if err != nil {
			return nil, startup, err
		}
		startup.SamplesChecked += checked
		startup.GenerationsChecked++
	}
	if err := ledger.RepairTail(); err != nil {
		return nil, startup, fmt.Errorf("repair receipt tail: %w", err)
	}
	// Finish an interrupted retirement: the durable record precedes object
	// release, so any leftover retired links are removed here.
	if _, retired := ledger.Retired(); retired > 0 {
		removed, err := paths.RemoveRetired(retired)
		if err != nil {
			return nil, startup, fmt.Errorf("finish retirement: %w", err)
		}
		startup.RetiredRemoved = removed
	}
	if err := paths.RemoveUnpublished(state.Generation.Number); err != nil {
		return nil, startup, fmt.Errorf("remove unpublished pins: %w", err)
	}
	if state.Generation.Number == 0 {
		file, err := bootstrap(paths, ledger)
		return file, startup, err
	}
	file, err := paths.OpenGeneration(state.Generation, true)
	if err != nil {
		return nil, startup, err
	}
	startup.DataTailBytes, err = file.TrimTo(state.Offset)
	if err != nil {
		file.Close()
		return nil, startup, err
	}
	return file, startup, nil
}

func bootstrap(paths spool.Partition, ledger *receipt.Ledger) (*spool.Object, error) {
	file, err := paths.OpenInitial()
	if err != nil {
		return nil, err
	}
	generation := receipt.Generation{
		Number:      1,
		Identity:    file.Identity,
		PublishedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if err := ledger.AddGeneration(generation); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

func checkObject(paths spool.Partition, ledger *receipt.Ledger, bounds receipt.Bounds, active bool) (uint64, error) {
	file, err := paths.OpenGeneration(bounds.Generation, false)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	size, err := file.Stat()
	if err != nil {
		return 0, err
	}
	if size < bounds.Offset || !active && size != bounds.Offset {
		return 0, fmt.Errorf("%w: generation %d size %d expected %d", spool.ErrData, bounds.Generation.Number, size, bounds.Offset)
	}
	const scanLimit = 256
	start := bounds.Generation.After
	for after := start; after < bounds.Through; {
		refs, _, err := ledger.List(after, bounds.Through, scanLimit)
		if err != nil {
			return 0, err
		}
		for _, ref := range refs {
			if _, err := file.ReadSample(ref); err != nil {
				return 0, err
			}
			after = ref.Sequence
		}
	}
	return bounds.Through - start, nil
}
