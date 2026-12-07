package logic

import "testing"

func TestNewDrawIDDeterministic(t *testing.T) {
	a := newDrawID(12345, "newbie-carnival", "u1")
	b := newDrawID(12345, "newbie-carnival", "u1")
	if a != b {
		t.Fatalf("same seed must yield same draw id: %s != %s", a, b)
	}
}

func TestNewDrawIDDistinct(t *testing.T) {
	a := newDrawID(1, "p", "u")
	b := newDrawID(2, "p", "u")
	if a == b {
		t.Fatal("different seeds must yield different draw ids")
	}
	if len(a) < 10 {
		t.Fatalf("draw id too short: %s", a)
	}
}
