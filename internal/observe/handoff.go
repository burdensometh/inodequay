package observe

import "inodequay/internal/receipt"

type HandoffEvidence struct {
	Process   Process        `json:"process"`
	Partition string         `json:"partition"`
	Operation string         `json:"operation"`
	Published GenerationInfo `json:"published"`
	Current   receipt.State  `json:"current"`
}

func (s *Service) Handoff(name, operation string) (HandoffEvidence, error) {
	lane, err := s.group.Lane(name)
	if err != nil {
		return HandoffEvidence{}, err
	}
	bounds, current, err := lane.Handoff(operation)
	if err != nil {
		return HandoffEvidence{}, err
	}
	return HandoffEvidence{
		Process: s.Process(), Partition: name, Operation: operation,
		Published: GenerationInfo{
			Generation: bounds.Generation, Through: bounds.Through, CommittedBytes: bounds.Offset,
			Active: bounds.Generation.Number == current.Generation.Number, Retired: bounds.Retired,
		},
		Current: current,
	}, nil
}
