package node

import "github.com/RidiculousCircumstances/stream-miner-siphon/internal/api"

func sameClaimRoute(left, right api.ClaimedDelivery) bool {
	a, b := left.Envelope, right.Envelope
	if a == nil || b == nil {
		return a == b
	}
	if a.InstallationID != b.InstallationID || a.ProtocolVersion != b.ProtocolVersion || a.FeedAlias != b.FeedAlias || a.SourceGroupAlias != b.SourceGroupAlias || a.ConsumerAlias != b.ConsumerAlias || a.DestinationAlias != b.DestinationAlias {
		return false
	}
	if a.SourceKey == nil || b.SourceKey == nil {
		return a.SourceKey == b.SourceKey
	}
	return *a.SourceKey == *b.SourceKey
}

// A pool pins one endpoint and credential context. Coalesce only compatible
// claims already present; no timer or speculative admission is introduced.
func (p *transferPool) takeReadyClaims() []api.ClaimedDelivery {
	all := make([]api.ClaimedDelivery, 0, p.pending)
	for _, group := range p.awaitingGrants {
		all = append(all, group...)
	}
	compatible := make([]api.ClaimedDelivery, 0, len(all))
	for _, claim := range all {
		if sameClaimRoute(all[0], claim) {
			compatible = append(compatible, claim)
		}
	}
	count := p.grantLimit(compatible)
	chosen := compatible[:count]
	ids := make(map[int]bool, count)
	for _, claim := range chosen {
		ids[claimedDeliveryID(claim)] = true
	}
	remaining := make([]api.ClaimedDelivery, 0, len(all)-count)
	for _, claim := range all {
		if !ids[claimedDeliveryID(claim)] {
			remaining = append(remaining, claim)
		}
	}
	p.awaitingGrants = nil
	if len(remaining) > 0 {
		p.awaitingGrants = [][]api.ClaimedDelivery{remaining}
	}
	return chosen
}
