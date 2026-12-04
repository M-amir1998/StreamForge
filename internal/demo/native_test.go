package demo

import (
	"context"
	"testing"
)

// The native demo's counts must reconcile exactly.
func TestNativeReconciles(t *testing.T) {
	rep, err := RunNative(context.Background(), NativeOptions{Events: 1500, Seed: 7, Partitions: 3, DuplicateRate: 0.05, InvalidRate: 0.03, InjectCorrupt: 2, InjectUnknownVersion: 3})
	if err != nil {
		t.Fatal(err)
	}
	g := rep.Generated
	if g["normal"]+g["duplicate"]+g["invalid"] != 1500 {
		t.Fatalf("generated %v", g)
	}
	if rep.AdmissionAccepted != g["normal"]+g["duplicate"] || rep.AdmissionRejected["invalid_payload"] != g["invalid"] {
		t.Fatalf("admission %d %v", rep.AdmissionAccepted, rep.AdmissionRejected)
	}
	if rep.RawRecords != rep.AdmissionAccepted+5 {
		t.Fatalf("raw %d", rep.RawRecords)
	}
	if rep.Dispositions["ACCEPTED"] != int64(rep.AdmissionAccepted) || rep.Dispositions["REJECTED"] != 3 || rep.Dispositions["TERMINAL_ERROR"] != 2 {
		t.Fatalf("dispositions %v", rep.Dispositions)
	}
	if rep.TopicRecords["sf.dlq.v1"] != 3 || rep.TopicRecords["sf.quarantine.v1"] != 2 || rep.TopicRecords["sf.normalized.v1"] != rep.AdmissionAccepted {
		t.Fatalf("topics %v", rep.TopicRecords)
	}
	if rep.UniqueNormalizedIDs != rep.UniqueAcceptedEvents || rep.UniqueAcceptedEvents != g["normal"] || rep.TotalLag != 0 {
		t.Fatalf("unique %d/%d lag %d", rep.UniqueNormalizedIDs, rep.UniqueAcceptedEvents, rep.TotalLag)
	}
}
