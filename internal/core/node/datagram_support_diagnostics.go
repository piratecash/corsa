package node

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/piratecash/corsa/internal/core/domain"
)

type datagramSupportReport struct {
	Enabled  bool                                   `json:"enabled"`
	Families map[domain.DType]datagramFamilySupport `json:"families"`
}

type datagramFamilySupport struct {
	Selected       bool   `json:"selected"`
	Confirmed      bool   `json:"confirmed"`
	Source         string `json:"source"`
	AgeSeconds     *int64 `json:"age_seconds"`
	Fresh          bool   `json:"fresh"`
	PreferDatagram bool   `json:"prefer_datagram"`
	FallbackReason string `json:"fallback_reason"`
}

// ExplainDatagramSupport reports destination evidence even before opt-in.
// It does not probe routes, renew evidence, count attempts or apply refusals.
func (s *Service) ExplainDatagramSupport(peer domain.PeerIdentity) (json.RawMessage, error) {
	if s == nil || s.identity == nil {
		return nil, domain.ErrDatagramStateUnavailable
	}
	if peer.IsZero() || s.isSelfIdentity(peer) {
		return nil, errors.New("datagram support requires a non-local identity")
	}
	layer := s.datagramLayer()
	report := datagramSupportReport{
		Enabled:  layer != nil,
		Families: make(map[domain.DType]datagramFamilySupport, len(datagramFamilies)),
	}
	now := time.Now()
	for _, dtype := range datagramFamilies {
		c := &s.datagramChoices
		c.mu.Lock()
		after, selected := c.peers[dtype][peer]
		if !selected {
			// A subsequent opt-in inherits the failure on this session.
			after = c.deselected[dtype][peer]
		}
		c.mu.Unlock()

		family := datagramFamilySupport{Selected: selected, Source: "none", FallbackReason: "disabled"}
		if layer != nil {
			evidence := s.inspectDatagramSupport(layer.network, peer, dtype, after, now)
			family = evidence.describe(selected, now)
		}
		report.Families[dtype] = family
	}
	return json.Marshal(report)
}

func (d datagramSupport) describe(selected bool, now time.Time) datagramFamilySupport {
	result := datagramFamilySupport{
		Selected:       selected,
		Confirmed:      d.state == supportConfirmed,
		Source:         d.source,
		Fresh:          d.fresh(),
		PreferDatagram: selected && d.state == supportConfirmed,
	}
	if !d.at.IsZero() && !d.at.After(now) {
		age := int64(elapsedIncludingSuspend(now, d.at) / time.Second)
		result.AgeSeconds = &age
	}
	switch {
	case !selected:
		result.FallbackReason = "not_selected"
	case !result.Confirmed:
		result.FallbackReason = string(d.state)
	}
	return result
}
