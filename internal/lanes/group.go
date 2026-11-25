package lanes

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"inodequay/internal/spool"
)

const MaxPartitions = 64

type Group struct {
	root  *spool.Root
	lanes map[string]*Lane
	names []string
	once  sync.Once
	done  chan struct{}
	err   error
}

func OpenGroup(dir string, names []string, cfg Config) (*Group, error) {
	if len(names) == 0 || len(names) > MaxPartitions {
		return nil, fmt.Errorf("expected 1–%d partitions", MaxPartitions)
	}
	ordered := slices.Clone(names)
	slices.Sort(ordered)
	for i, name := range ordered {
		if !spool.NameOK(name) || i > 0 && name == ordered[i-1] {
			return nil, fmt.Errorf("invalid or duplicate partition %q", name)
		}
	}
	root, err := spool.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	g := &Group{root: root, lanes: make(map[string]*Lane), done: make(chan struct{})}
	for _, name := range ordered {
		path, err := root.Partition(name)
		if err == nil {
			var l *Lane
			l, err = Open(path, cfg)
			if err == nil {
				g.lanes[name] = l
				g.names = append(g.names, name)
			}
		}
		if err != nil {
			return nil, errors.Join(fmt.Errorf("open partition %s: %w", name, err), g.Close(context.Background()))
		}
	}
	return g, nil
}

func (g *Group) Lane(name string) (*Lane, error) {
	l, ok := g.lanes[name]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknown, name)
	}
	return l, nil
}

func (g *Group) Names() []string {
	return slices.Clone(g.names)
}

func (g *Group) Close(ctx context.Context) error {
	g.once.Do(func() {
		for _, name := range g.names {
			g.lanes[name].BeginClose()
		}
		go g.finish()
	})
	select {
	case <-g.done:
		return g.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *Group) finish() {
	defer close(g.done)
	for _, name := range g.names {
		if err := g.lanes[name].Wait(context.Background()); err != nil {
			g.err = errors.Join(g.err, fmt.Errorf("close %s: %w", name, err))
		}
	}
	g.err = errors.Join(g.err, g.root.Close())
}

func (g *Group) WaitDrained(ctx context.Context, name string) (Barrier, error) {
	l, err := g.Lane(name)
	if err != nil {
		return Barrier{}, err
	}
	for {
		ch, err := l.Marker()
		if err == nil {
			select {
			case result := <-ch:
				return result, nil
			case <-ctx.Done():
				return Barrier{}, ctx.Err()
			}
		}
		if !errors.Is(err, ErrBusy) {
			return Barrier{}, err
		}
		timer := time.NewTimer(5 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return Barrier{}, ctx.Err()
		case <-timer.C:
		}
	}
}
