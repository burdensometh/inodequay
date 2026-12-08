package ingress

import (
	"net/http"
	"sort"

	"inodequay/internal/control"
)

// groupRotateBody accepts the group rotation request under the canonical
// field names plus a small set of equivalent spellings used by operators and
// tooling. The service is local and trusted; unknown fields are ignored.
type groupRotateBody struct {
	Key                 string            `json:"key"`
	Partitions          []string          `json:"partitions"`
	Partition           string            `json:"partition"`
	Names               []string          `json:"names"`
	Targets             []string          `json:"targets"`
	Group               []string          `json:"group"`
	ExpectedGeneration  uint64            `json:"expected_generation"`
	ExpectedGenerations map[string]uint64 `json:"expected_generations"`
	Generations         map[string]uint64 `json:"generations"`
	Items               []groupRotateItem `json:"items"`
}

type groupRotateItem struct {
	Partition          string `json:"partition"`
	Name               string `json:"name"`
	ExpectedGeneration uint64 `json:"expected_generation"`
}

func (b groupRotateBody) toRequest() control.GroupRotationRequest {
	// Preserve the supplied order and repetitions: the control layer validates
	// the set (sorting and rejecting repeats) exactly like /v1/drains.
	names := make([]string, 0, 4)
	addName := func(name string) {
		if name != "" {
			names = append(names, name)
		}
	}
	for _, name := range b.Partitions {
		addName(name)
	}
	for _, name := range b.Names {
		addName(name)
	}
	for _, name := range b.Targets {
		addName(name)
	}
	for _, name := range b.Group {
		addName(name)
	}
	if b.Partition != "" {
		addName(b.Partition)
	}
	fences := make(map[string]uint64)
	for name, gen := range b.Generations {
		if gen != 0 {
			fences[name] = gen
		}
	}
	for name, gen := range b.ExpectedGenerations {
		if gen != 0 {
			fences[name] = gen // canonical map wins over the alias
		}
	}
	for _, item := range b.Items {
		name := item.Partition
		if name == "" {
			name = item.Name
		}
		addName(name)
		if item.ExpectedGeneration != 0 {
			fences[name] = item.ExpectedGeneration
		}
	}
	if len(fences) > 0 && len(names) == 0 {
		for name := range fences {
			addName(name)
		}
		sort.Strings(names)
	}
	return control.GroupRotationRequest{
		Key:                 b.Key,
		Partitions:          names,
		ExpectedGeneration:  b.ExpectedGeneration,
		ExpectedGenerations: fences,
	}
}

func (s *Server) groupRotate(w http.ResponseWriter, r *http.Request) {
	if !noQuery(w, r) {
		return
	}
	var body groupRotateBody
	if err := decodeBodyLenient(w, r, maxControlBody, &body); err != nil {
		replyError(w, err)
		return
	}
	op, err := s.control.GroupRotate(body.toRequest())
	if err != nil {
		replyError(w, err)
		return
	}
	sendOperation(w, op, true)
}
