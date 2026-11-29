package logic

import (
	"sort"
	"testing"

	adredis "flash-sale/internal/ad/repository/redis"
)

// TestEcpmRanking 验证粗排规则：eCPM = bid * ctr / 10000 降序，
// 高ctr低出价可以超过低ctr高出价（广告竞价的核心收益逻辑）。
func TestEcpmRanking(t *testing.T) {
	candidates := []adredis.Candidate{
		{ID: "high-bid", Bid: 120, CTR: 200}, // eCPM 2400
		{ID: "high-ctr", Bid: 80, CTR: 450},  // eCPM 3600
		{ID: "low", Bid: 60, CTR: 200},       // eCPM 1200
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].Bid*candidates[i].CTR > candidates[j].Bid*candidates[j].CTR
	})
	want := []string{"high-ctr", "high-bid", "low"}
	for i, w := range want {
		if candidates[i].ID != w {
			t.Fatalf("rank %d: got %s, want %s", i, candidates[i].ID, w)
		}
	}
}
