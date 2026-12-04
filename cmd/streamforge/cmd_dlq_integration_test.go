//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/app"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/processor"
	"github.com/M-amir1998/StreamForge/internal/replay"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// dlq list and replay against real Kafka: listing is tenant-scoped, the dry
// run publishes nothing, execution needs a reason and an admin token,
// replays every matched dead letter to the raw topic with the replay ID and
// writes the audit trail.
func TestDLQCommand(t *testing.T) {
	if os.Getenv("SF_KAFKA_BROKERS") == "" {
		t.Skip("SF_KAFKA_BROKERS not set; run scripts/test/integration.sh")
	}
	ctx := context.Background()
	seq := time.Now().UnixNano() % 1_000_000_000
	tenant, other := fmt.Sprintf("tenant-dlq-%d", seq), fmt.Sprintf("tenant-dlqo-%d", seq)
	dir := t.TempDir()
	h := func(s string) string { x := sha256.Sum256([]byte(s)); return hex.EncodeToString(x[:]) }
	tokens := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokens, []byte(`[{"token_sha256":"`+h("admin-tok")+`","subject":"ops","tenant_id":"`+tenant+`","scopes":["admin"]},`+
		`{"token_sha256":"`+h("query-tok")+`","subject":"q","tenant_id":"`+tenant+`","scopes":["query"]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	adminFile, queryFile := filepath.Join(dir, "admin"), filepath.Join(dir, "query")
	for f, tok := range map[string]string{adminFile: "admin-tok\n", queryFile: "query-tok"} {
		if err := os.WriteFile(f, []byte(tok), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := config.DefaultProcessor()
	if err := config.Load("", &cfg, nil); err != nil {
		t.Fatal(err)
	}
	tr, err := app.OpenTransport(ctx, cfg.Broker, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	if err := tr.EnsureTopics(ctx, topics.Local(cfg.Broker.Partitions)); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Second)
	var letters []*broker.Record
	var ids []string
	for i, tn := range []string{tenant, tenant, tenant, other} {
		id := fmt.Sprintf("dlq-%d-%d", seq, i)
		ids = append(ids, id)
		raw, err := event.EncodeEnvelope(&event.Envelope{EventID: id, TenantID: tn, SourceID: "h1", EventType: "infra.health", SchemaVersion: 1,
			EventTime: at, ReceivedAt: at, PartitionKey: tn + "/h1", Payload: json.RawMessage(`{"host":"h1","cpu_pct":1,"mem_pct":2,"healthy":true}`)})
		if err != nil {
			t.Fatal(err)
		}
		d := &dlq.Record{Kind: dlq.KindDeadLetter, TenantID: tn, EventID: id, EventType: "infra.health", SourceTopic: topics.Raw, Stage: processor.Stage,
			ProcessingVersion: "v1", ReasonCode: "it_reason", Attempts: 1, FirstFailureAt: at, LastFailureAt: at}
		d.SetOriginal(raw)
		v, err := d.Encode()
		if err != nil {
			t.Fatal(err)
		}
		letters = append(letters, &broker.Record{Topic: topics.DLQ, Key: d.Key(), Value: v})
	}
	for _, r := range tr.Producer.Produce(ctx, letters...) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	cli := func(args ...string) (string, string, int) {
		var out, errb bytes.Buffer
		code := run(ctx, append([]string{"dlq"}, args...), &out, &errb)
		return out.String(), errb.String(), code
	}
	common := []string{"-tokens", tokens, "-token-file", adminFile, "-reason-code", "it_reason", "-timeout", "60s"}

	out, errOut, code := cli(append([]string{"list"}, common...)...)
	if code != 0 || strings.Count(out, "\n") != 3 || strings.Contains(out, other) || strings.Contains(out, `"original"`) {
		t.Fatalf("list: %d\n%s\n%s", code, out, errOut)
	}
	if _, errOut, code := cli("list", "-tokens", tokens, "-token-file", queryFile); code == 0 || !strings.Contains(errOut, "admin") {
		t.Fatalf("query token listed dead letters: %d %s", code, errOut)
	}
	if _, errOut, code := cli(append([]string{"list", "-tenant", other}, common...)...); code == 0 {
		t.Fatalf("other tenant listed: %s", errOut)
	}
	replayed := func() map[string][]string {
		got := map[string][]string{}
		rctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		if err := tr.ReadTopic(rctx, topics.Raw, func(r *broker.Record) error {
			for _, id := range ids {
				if bytes.Contains(r.Value, []byte(`"`+id+`"`)) {
					rid, _ := dlq.ReplayOf(r)
					got[id] = append(got[id], rid)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	out, errOut, code = cli(append([]string{"replay"}, common...)...)
	if code != 0 || strings.Count(out, `"target":"`+topics.Raw+`"`) != 3 || !strings.Contains(errOut, "dry run") || len(replayed()) != 0 {
		t.Fatalf("dry run: %d\n%s\n%s", code, out, errOut)
	}
	if _, _, code := cli(append([]string{"replay", "-execute"}, common...)...); code != 2 {
		t.Fatalf("execute without reason: exit %d", code)
	}
	_, errOut, code = cli(append([]string{"replay", "-execute", "-reason", "integration test replay"}, common...)...)
	m := regexp.MustCompile(`replay (rp-[0-9a-z-]+): replayed 3, skipped 0, failed 0`).FindStringSubmatch(errOut)
	if code != 0 || m == nil {
		t.Fatalf("execute: %d %s", code, errOut)
	}
	got := replayed()
	if len(got) != 3 || got[ids[3]] != nil {
		t.Fatalf("replayed %v", got)
	}
	for _, id := range ids[:3] {
		if len(got[id]) != 1 || got[id][0] != m[1] {
			t.Fatalf("%s replayed as %v, want one record with %s", id, got[id], m[1])
		}
	}
	var phases []string
	rctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := tr.ReadTopic(rctx, topics.Audit, func(r *broker.Record) error {
		var a replay.AuditRecord
		if json.Unmarshal(r.Value, &a) == nil && a.ReplayID == m[1] {
			phases = append(phases, a.Phase)
			if a.Actor != "ops" || a.TenantID != tenant || a.Reason != "integration test replay" {
				t.Errorf("audit %+v", a)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(phases, ",") != "intent,result" {
		t.Fatalf("audit phases %v", phases)
	}
	t.Logf("dlq list: 3 of the tenant's dead letters; dry run published nothing; replay %s republished 3 to %s with the replay ID; audit intent and result written", m[1], topics.Raw)
}
