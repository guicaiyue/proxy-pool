package runtime

import (
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func candidateHealth(ewma float64) domain.ChainCandidateHealth {
	lat := int64(ewma)
	now := time.Now().UTC()
	return domain.ChainCandidateHealth{
		State:        domain.HealthHealthy,
		LatencyMS:    &lat,
		EWMAms:       ewma,
		P95ms:        ewma,
		SampleCount:  10,
		SuccessCount: 10,
		Source:       "active",
		CheckedAt:    &now,
		UpdatedAt:    now,
	}
}
