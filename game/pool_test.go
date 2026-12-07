package game

import "testing"

func TestGetPool(t *testing.T) {
	p, err := GetPool("newbie-carnival")
	if err != nil {
		t.Fatalf("GetPool: %v", err)
	}
	if len(p.Prizes) == 0 {
		t.Fatal("pool has no prizes")
	}
	if p.Threshold <= 0 {
		t.Fatalf("threshold must be positive, got %d", p.Threshold)
	}
	totalWeight := 0
	for _, prize := range p.Prizes {
		if prize.Weight <= 0 {
			t.Fatalf("prize %s weight must be positive", prize.ID)
		}
		totalWeight += prize.Weight
	}
	if totalWeight <= 0 {
		t.Fatal("total weight must be positive")
	}
}

func TestGetPoolUnknown(t *testing.T) {
	if _, err := GetPool("not-exist"); err == nil {
		t.Fatal("expected error for unknown pool")
	}
}

func TestIsRare(t *testing.T) {
	cases := map[string]bool{
		"common": false, "rare": false, "epic": true, "legendary": true,
	}
	for rarity, want := range cases {
		if got := IsRare(rarity); got != want {
			t.Fatalf("IsRare(%q)=%v want %v", rarity, got, want)
		}
	}
}
