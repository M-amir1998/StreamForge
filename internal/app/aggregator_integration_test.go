//go:build integration

package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/pgproj"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/postgres/pgtest"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
)

// serve ingest → Kafka → serve processor → Kafka → serve aggregator →
// PostgreSQL, all through the real service entry points. The batch is
// submitted twice (a client retry): windows must count every event once.
func TestIngestProcessorAggregatorKafkaPostgres(t *testing.T) {
	b := os.Getenv("SF_KAFKA_BROKERS")
	if b == "" {
		t.Skip("SF_KAFKA_BROKERS not set; run scripts/test/integration.sh")
	}
	db := pgtest.FreshDB(t, "app")
	brokers := strings.Split(b, ",")
	run := time.Now().UnixNano()
	tenant := fmt.Sprintf("tenant-agg-%d", run%1_000_000_000)
	dir := t.TempDir()
	sum := sha256.Sum256([]byte("tok"))
	tf := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tf, []byte(`[{"token_sha256":"`+hex.EncodeToString(sum[:])+`","subject":"t","tenant_id":"`+tenant+`","scopes":["ingest"]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	icfg := config.DefaultIngest()
	icfg.Broker.Brokers, icfg.TokensFile = brokers, tf
	icfg.HTTPAddr, icfg.GRPCAddr, icfg.AdminAddr = freeAddr(t), "", freeAddr(t)
	pcfg := config.DefaultProcessor()
	pcfg.Broker.Brokers, pcfg.AdminAddr = brokers, freeAddr(t)
	pcfg.Consumer.Group = fmt.Sprintf("it-processor-%d", run)
	pcfg.Consumer.CommitInterval = config.Duration{Duration: 100 * time.Millisecond}
	acfg := config.DefaultAggregator()
	acfg.Broker.Brokers, acfg.AdminAddr = brokers, freeAddr(t)
	acfg.Consumer.Group = fmt.Sprintf("it-aggregator-%d", run)
	acfg.Consumer.CommitInterval = config.Duration{Duration: 100 * time.Millisecond}
	acfg.Postgres.DSN, acfg.Postgres.Password = db.DSN, db.Password
	scfg := config.DefaultSink()
	scfg.Broker.Brokers, scfg.AdminAddr = brokers, freeAddr(t)
	scfg.Consumer.Group = fmt.Sprintf("it-sink-%d", run)
	scfg.Consumer.CommitInterval = config.Duration{Duration: 100 * time.Millisecond}
	scfg.Postgres.DSN, scfg.Postgres.Password = db.DSN, db.Password // projection schema in the same database

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 4)
	go func() { done <- RunIngest(ctx, icfg, slog.New(slog.DiscardHandler)) }()
	waitReady(t, "http://"+icfg.AdminAddr+"/readyz")
	go func() { done <- RunProcessor(ctx, pcfg, slog.New(slog.DiscardHandler)) }()
	waitReady(t, "http://"+pcfg.AdminAddr+"/readyz")
	go func() { done <- RunAggregator(ctx, acfg, slog.New(slog.DiscardHandler)) }()
	waitReady(t, "http://"+acfg.AdminAddr+"/readyz")
	go func() { done <- RunSink(ctx, scfg, slog.New(slog.DiscardHandler)) }()
	waitReady(t, "http://"+scfg.AdminAddr+"/readyz")
	defer func() {
		cancel()
		for range 4 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	}()

	// Event times inside one known minute, in the recent past (accepted by the time policy).
	minute := time.Now().UTC().Truncate(time.Minute).Add(-2 * time.Minute)
	// The service's own window definition; events are in order per key, so
	// none is late and the input partition does not affect the result.
	o := statetest.NewSpecOracle(acfg.Window())
	o.AnyPartition = true
	var events []string
	for i := range 30 {
		id := fmt.Sprintf("agg-%d-%d", run, i)
		host := fmt.Sprintf("h%d", i%3)
		at := minute.Add(time.Duration(i) * time.Second)
		events = append(events, fmt.Sprintf(`{"event_id":%q,"source_id":"dev-%d","event_type":"infra.health","schema_version":1,"event_time":%q,"payload":{"host":%q,"cpu_pct":%d,"mem_pct":1,"healthy":%v}}`,
			id, i%3, at.Format(time.RFC3339Nano), host, i, i%4 != 0))
		unhealthy := int64(0)
		if i%4 == 0 {
			unhealthy = 1_000_000
		}
		o.Add(state.Contribution{TenantID: tenant, EventID: id, SemanticHash: "x", AggregationKey: "infra.health|" + host, EventTime: at,
			Metrics: []state.Metric{{Name: "cpu_pct", Micro: int64(i) * 1_000_000}, {Name: "mem_pct", Micro: 1_000_000}, {Name: "unhealthy", Micro: unhealthy}}})
	}
	body := `{"events":[` + strings.Join(events, ",") + `]}`
	for range 2 { // the second submission is a client retry of the same batch
		req, _ := http.NewRequest(http.MethodPost, "http://"+icfg.HTTPAddr+"/v1/events/batch", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
			t.Fatalf("batch status %d", resp.StatusCode)
		}
	}

	store := pgtest.Open(t, db) // reads the database the aggregator writes
	deadline := time.Now().Add(90 * time.Second)
	for {
		n, err := store.InboxCount(context.Background(), acfg.StateStage)
		ws, _ := store.Windows(context.Background(), acfg.StateStage, tenant, 0)
		var count int64
		for _, w := range ws {
			if w.Key.Metric == "cpu_pct" {
				count += w.Count
			}
		}
		if err == nil && count >= 30 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("aggregator applied %d of 30 events (inbox %d, err %v)", count, n, err)
		}
		time.Sleep(200 * time.Millisecond) // polling durable state written by another service
	}
	o.Check(t, store, acfg.StateStage, tenant)

	// The service's relay drains the outbox to the aggregate topic.
	var st struct {
		StateStage string           `json:"state_stage"`
		Stats      map[string]int64 `json:"stats"`
		Outbox     struct {
			RelayEnabled bool  `json:"relay_enabled"`
			Pending      int64 `json:"pending"`
			Published    int64 `json:"published"`
		} `json:"outbox"`
	}
	var raw []byte
	deadline = time.Now().Add(30 * time.Second)
	for {
		resp, err := http.Get("http://" + acfg.AdminAddr + "/status")
		if err != nil {
			t.Fatal(err)
		}
		raw, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if err := json.Unmarshal(raw, &st); err != nil {
			t.Fatalf("status: %s (%v)", raw, err)
		}
		if st.Outbox.Pending == 0 && st.Outbox.Published > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("outbox not drained: %s", raw)
		}
		time.Sleep(200 * time.Millisecond) // polling another service's status
	}
	if st.StateStage != acfg.StateStage || st.Stats["applied"] < 30 || st.Stats["duplicates"] < 30 || !st.Outbox.RelayEnabled ||
		st.Outbox.Published != st.Stats["outbox_emitted"] {
		t.Fatalf("status: %s", raw)
	}
	// serve sink projects the aggregate topic; the projection reconciles
	// with the state for this run's tenant (the shared topic also holds
	// earlier runs' tenants).
	proj := pgproj.New(store.Pool(), 5*time.Second)
	var rep analytics.Report
	var err error
	deadline = time.Now().Add(30 * time.Second)
	for {
		rep, err = analytics.Reconcile(context.Background(), store, proj, acfg.StateStage, tenant)
		if err == nil && rep.Consistent() && rep.Matching > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("projection did not converge: %+v %v", rep, err)
		}
		time.Sleep(200 * time.Millisecond) // polling another service's output
	}
	t.Logf("serve aggregator: 60 submissions (30 unique), applied %d, duplicates %d, windows equal the oracle; relay published all %d window revisions; serve sink projected them: %d windows reconcile with the state",
		st.Stats["applied"], st.Stats["duplicates"], st.Outbox.Published, rep.Matching)
}
