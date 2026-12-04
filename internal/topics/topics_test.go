package topics

import "testing"

func TestLocalSpecsValid(t *testing.T) {
	seen := map[string]bool{}
	for _, s := range Local(4) {
		if err := s.Validate(); err != nil {
			t.Fatal(err)
		}
		if seen[s.Name] {
			t.Fatalf("duplicate %s", s.Name)
		}
		seen[s.Name] = true
		if s.RetentionBytes <= 0 || s.RetentionMS <= 0 {
			t.Fatalf("%s: unbounded retention in local profile", s.Name)
		}
	}
	bad := []Spec{{Name: "a b", Partitions: 1, ReplicationFactor: 1, MinInSyncReplicas: 1, CleanupPolicy: "delete"},
		{Name: "x", Partitions: 0, ReplicationFactor: 1, MinInSyncReplicas: 1, CleanupPolicy: "delete"},
		{Name: "x", Partitions: 1, ReplicationFactor: 1, MinInSyncReplicas: 2, CleanupPolicy: "delete"}}
	for _, s := range bad {
		if s.Validate() == nil {
			t.Errorf("accepted %+v", s)
		}
	}
}
