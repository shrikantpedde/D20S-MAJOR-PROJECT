package eventstore

import "testing"

func TestAddEvictsOldestAndAllReturnsNewestFirst(t *testing.T) {
	s := New(3)
	s.Add("E1", "node-1", "d1")
	s.Add("E2", "node-2", "d2")
	s.Add("E3", "node-3", "d3")
	s.Add("E4", "node-4", "d4")

	all := s.All()
	if len(all) != 3 {
		t.Fatalf("expected 3 events after eviction, got %d", len(all))
	}

	if all[0].Type != "E4" || all[1].Type != "E3" || all[2].Type != "E2" {
		t.Fatalf("unexpected event order: %+v", all)
	}
}

func TestNewDefaultCapacityWhenInvalid(t *testing.T) {
	s := New(0)
	for i := 0; i < 110; i++ {
		s.Add("E", "node", "d")
	}
	all := s.All()
	if len(all) != 100 {
		t.Fatalf("expected default max length 100, got %d", len(all))
	}
}

func TestAllReturnsCopy(t *testing.T) {
	s := New(2)
	s.Add("E1", "node-1", "d1")
	s.Add("E2", "node-2", "d2")

	got := s.All()
	if len(got) != 2 {
		t.Fatalf("expected 2 events, got %d", len(got))
	}
	got[0].Type = "MUTATED"

	again := s.All()
	if again[0].Type == "MUTATED" {
		t.Fatal("store leaked internal state through returned slice")
	}
}
