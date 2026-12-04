package topics

import "testing"

func TestLocalSpecsValid(t *testing.T) {
	seen := map[string]bool{}
	var total int64
	for _, s := range Local(4) {
		if err := s.Validate(); err != nil {
			t.Fatal(err)
		}
		if seen[s.Name] {
			t.Fatalf("duplicate %s", s.Name)
		}
		seen[s.Name] = true
		total += int64(s.Partitions) * (s.RetentionBytes + int64(s.SegmentBytes))
		if s.RetentionBytes <= 0 || s.RetentionMS <= 0 {
			t.Fatalf("%s: unbounded retention in local profile", s.Name)
		}
	}
	if total != 592<<20 {
		t.Fatalf("documented worst-case disk bound is 592 MiB, computed %d MiB", total>>20)
	}
	bad := []Spec{{Name: "a b", Partitions: 1, ReplicationFactor: 1, MinInSyncReplicas: 1, CleanupPolicy: "delete", SegmentBytes: 1 << 20},
		{Name: "x", Partitions: 0, ReplicationFactor: 1, MinInSyncReplicas: 1, CleanupPolicy: "delete"},
		{Name: "x", Partitions: 1, ReplicationFactor: 1, MinInSyncReplicas: 2, CleanupPolicy: "delete", SegmentBytes: 1 << 20},
		{Name: "x", Partitions: 1, ReplicationFactor: 1, MinInSyncReplicas: 1, CleanupPolicy: "delete", RetentionBytes: 8 << 20, SegmentBytes: 1 << 30}}
	for _, s := range bad {
		if s.Validate() == nil {
			t.Errorf("accepted %+v", s)
		}
	}
}
