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
	"sync"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/accounting"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/pgproj"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/postgres/pgtest"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/topics"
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
	itok, qtok := randomToken(t), randomToken(t)
	sum := sha256.Sum256([]byte(itok))
	qsum := sha256.Sum256([]byte(qtok))
	tf := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tf, []byte(`[{"token_sha256":"`+hex.EncodeToString(sum[:])+`","subject":"t","tenant_id":"`+tenant+`","scopes":["ingest"]},`+
		`{"token_sha256":"`+hex.EncodeToString(qsum[:])+`","subject":"q","tenant_id":"`+tenant+`","scopes":["query"]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	icfg := config.DefaultIngest()
	icfg.Broker.Brokers, icfg.TokensFile = brokers, tf
	icfg.HTTPAddr, icfg.GRPCAddr, icfg.AdminAddr = freeAddr(t), freeAddr(t), freeAddr(t)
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
	qcfg := config.DefaultQuery()
	qcfg.HTTPAddr, qcfg.AdminAddr, qcfg.TokensFile, qcfg.Stage = freeAddr(t), freeAddr(t), tf, acfg.StateStage
	qcfg.State.DSN, qcfg.State.Password = db.DSN, db.Password
	qcfg.Postgres.DSN, qcfg.Postgres.Password = db.DSN, db.Password

	traceDir := t.TempDir()
	for _, c := range []*config.Common{&icfg.Common, &pcfg.Common, &acfg.Common, &scfg.Common, &qcfg.Common} {
		c.ProbeInterval = config.Duration{Duration: 200 * time.Millisecond}
		c.DiskPath = traceDir // disk metrics against the default reserve
	}
	traceToFiles(traceDir, map[string]*config.Common{"ingest": &icfg.Common, "processor": &pcfg.Common, "aggregator": &acfg.Common,
		"sink": &scfg.Common, "query": &qcfg.Common})
	var logs logSink
	logger := func(svc string) *slog.Logger { return lifecycle.NewLoggerTo(&logs, svc, "it", "debug", 20) }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 5)
	go func() { done <- RunIngest(ctx, icfg, logger("ingest")) }()
	waitReady(t, "http://"+icfg.AdminAddr+"/readyz")
	go func() { done <- RunProcessor(ctx, pcfg, logger("processor")) }()
	waitReady(t, "http://"+pcfg.AdminAddr+"/readyz")
	go func() { done <- RunAggregator(ctx, acfg, logger("aggregator")) }()
	waitReady(t, "http://"+acfg.AdminAddr+"/readyz")
	go func() { done <- RunSink(ctx, scfg, logger("sink")) }()
	waitReady(t, "http://"+scfg.AdminAddr+"/readyz")
	go func() { done <- RunQuery(ctx, qcfg, logger("query")) }()
	waitReady(t, "http://"+qcfg.AdminAddr+"/readyz")
	stop := sync.OnceFunc(func() {
		cancel()
		for range 5 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	})
	defer stop()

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
	var attempts []accounting.Attempt
	for range 2 { // the second submission is a client retry of the same batch
		req, _ := http.NewRequest(http.MethodPost, "http://"+icfg.HTTPAddr+"/v1/events/batch", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+itok)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var br struct {
			Results []accounting.Attempt `json:"results"`
		}
		err = json.NewDecoder(resp.Body).Decode(&br)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
			t.Fatalf("batch status %d: %v", resp.StatusCode, err)
		}
		attempts = append(attempts, br.Results...)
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
	// serve query answers from the projection and from the state alike.
	for _, be := range []string{"projection", "state"} {
		var ts struct {
			Data []struct {
				Status string
				Count  int64
				Sum    *string
			}
			Meta struct{ Backend string }
		}
		queryGet(t, qtok, qcfg.HTTPAddr, "/v1/analytics/timeseries?metric=cpu_pct&resolution=1m&backend="+be+
			"&from="+minute.Format(time.RFC3339)+"&to="+minute.Add(2*time.Minute).Format(time.RFC3339), &ts)
		if len(ts.Data) != 2 || ts.Data[0].Count != 30 || ts.Data[0].Sum == nil || *ts.Data[0].Sum != "435.000000" ||
			ts.Data[1].Status != "no_data" || ts.Meta.Backend != be {
			t.Fatalf("%s timeseries: %+v", be, ts)
		}
		var ws struct{ Data []json.RawMessage }
		queryGet(t, qtok, qcfg.HTTPAddr, "/v1/analytics/windows?limit=1000&backend="+be, &ws)
		if len(ws.Data) != rep.StateWindows {
			t.Fatalf("%s windows: %d, state has %d", be, len(ws.Data), rep.StateWindows)
		}
	}
	// The accounting report over the client's outcomes: every accepted ID
	// is processed, and the duplicate submissions are counted as such.
	tr, err := OpenTransport(context.Background(), pcfg.Broker, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	lag := func(ctx context.Context) (int64, error) {
		var total int64
		for group, topic := range map[string]string{pcfg.Consumer.Group: topics.Raw, acfg.Consumer.Group: topics.Normalized} {
			ls, err := tr.Admin.Lag(ctx, group, topic)
			if err != nil {
				return -1, err
			}
			for _, l := range ls {
				if l.Lag < 0 {
					return -1, nil
				}
				total += l.Lag
			}
		}
		return total, nil
	}
	acc, err := accounting.Run(context.Background(), accounting.Sources{Lookup: store.Lookup, Windows: store.Windows, ReadDLQ: tr.ReadTopic, Lag: lag},
		tenant, acfg.StateStage, attempts, 30*time.Second, 200*time.Millisecond)
	if err != nil || !acc.ZeroLoss || !acc.Settled || acc.IDs != 30 || acc.DuplicateAttempts != 30 || acc.Classes[accounting.ClassProcessed] != 30 || acc.Windows != 9 {
		t.Fatalf("accounting %+v %v", acc, err)
	}
	t.Logf("accounting: %s", acc.Statement)
	checkServiceMetrics(t, tenant, []string{itok, qtok}, attempts, icfg.AdminAddr, pcfg, acfg, scfg, qcfg.AdminAddr)
	grpcRefused(t, icfg.GRPCAddr)
	fams := map[string]*family{}
	for _, addr := range []string{icfg.AdminAddr, pcfg.AdminAddr, acfg.AdminAddr, scfg.AdminAddr, qcfg.AdminAddr} {
		waitMetric(t, addr, "streamforge_disk_free_bytes", func(_ float64, ok bool) bool { return ok })
		scrapeFamilies(t, addr, fams)
	}
	checkObservabilityRefs(t, fams)
	stop() // flushes every service's spans
	checkLogs(t, logs.String(), []string{"ingest", "processor", "aggregator", "sink", "query"}, itok, qtok, db.Password)
	checkTraces(t, traceDir, itok, qtok, db.Password, tenant)
	t.Logf("serve aggregator: 60 submissions (30 unique), applied %d, duplicates %d, windows equal the oracle; relay published all %d window revisions; serve sink projected them: %d windows reconcile with the state; serve query returned them from both backends",
		st.Stats["applied"], st.Stats["duplicates"], st.Outbox.Published, rep.Matching)
}

func queryGet(t *testing.T, token, addr, path string, out any) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, "http://"+addr+path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s: %d %s", path, resp.StatusCode, raw)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

// checkServiceMetrics scrapes every service's /metrics after the run
// drained: counters equal the services' own /status numbers (one source),
// background probes report drained lag and outbox, the query and ingest
// APIs are counted by route pattern, and no label leaks a tenant or token.
func checkServiceMetrics(t *testing.T, tenant string, secrets []string, attempts []accounting.Attempt, ingestAdmin string, pcfg config.Processor,
	acfg config.Aggregator, scfg config.Sink, queryAdmin string) {
	t.Helper()
	status := func(addr string) map[string]int64 {
		var st struct {
			Stats map[string]int64 `json:"stats"`
		}
		resp, err := http.Get("http://" + addr + "/status")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
			t.Fatal(err)
		}
		return st.Stats
	}
	forbidden := append([]string{tenant}, secrets...)
	accepted := 0
	for _, a := range attempts {
		if a.Outcome == accounting.Accepted {
			accepted++
		}
	}
	// ingest
	s, names, values := scrape(t, ingestAdmin)
	checkLabels(t, "ingest", names, values, forbidden...)
	if s["streamforge_ingest_events_total{outcome=accepted}"] != float64(accepted) || accepted != 60 ||
		s["streamforge_http_requests_total{code=202,route=POST /v1/events/batch,server=ingest}"] != 2 ||
		s["streamforge_broker_produce_records_total{outcome=ok,topic="+topics.Raw+"}"] != 60 || s["streamforge_ready"] != 1 ||
		s["streamforge_build_info{service=ingest,version=dev}"] != 1 {
		t.Fatalf("ingest metrics: accepted %d, %v", accepted, pick(s, "ingest_", "http_requests", "produce_records", "ready", "build_info"))
	}
	// processor: the lag probe sees the group drained.
	lagKey := func(group, topic string) string {
		return "streamforge_consumer_lag_records{group=" + group + ",topic=" + topic + "}"
	}
	waitMetric(t, pcfg.AdminAddr, lagKey(pcfg.Consumer.Group, topics.Raw), func(v float64, ok bool) bool { return ok && v == 0 })
	st := status(pcfg.AdminAddr)
	s, names, values = scrape(t, pcfg.AdminAddr)
	checkLabels(t, "processor", names, values, forbidden...)
	g := pcfg.Consumer.Group
	if s["streamforge_processor_records_total{outcome=accepted}"] != float64(st["accepted"]) || st["accepted"] < 60 ||
		s["streamforge_consumer_events_total{event=handled,group="+g+"}"] != float64(st["handled"]) ||
		s["streamforge_consumer_events_total{event=commit,group="+g+"}"] != float64(st["commits"]) ||
		s["streamforge_consumer_lag_known{group="+g+",topic="+topics.Raw+"}"] != 1 ||
		s["streamforge_consumer_handle_duration_seconds{group="+g+",outcome=ok}_count"] < 1 ||
		s["streamforge_consumer_queued_records{group="+g+"}"] != 0 || s["streamforge_probe_up{probe=lag_"+g+"}"] != 1 {
		t.Fatalf("processor metrics vs status %v: %v", st, pick(s, "processor_", "consumer_", "probe_"))
	}
	// aggregator: outbox drained, event-time state observed.
	waitMetric(t, acfg.AdminAddr, "streamforge_outbox_pending_rows", func(v float64, ok bool) bool { return ok && v == 0 })
	waitMetric(t, acfg.AdminAddr, lagKey(acfg.Consumer.Group, topics.Normalized), func(v float64, ok bool) bool { return ok && v == 0 })
	st = status(acfg.AdminAddr)
	s, names, values = scrape(t, acfg.AdminAddr)
	checkLabels(t, "aggregator", names, values, forbidden...)
	if s["streamforge_aggregator_events_total{outcome=applied}"] != float64(st["applied"]) ||
		s["streamforge_aggregator_events_total{outcome=duplicate}"] != float64(st["duplicates"]) ||
		s["streamforge_outbox_rows_written_total"] != float64(st["outbox_emitted"]) ||
		s["streamforge_outbox_relay_rows_total{event=published}"] != float64(st["outbox_emitted"]) ||
		s["streamforge_probe_up{probe=outbox}"] != 1 || s["streamforge_probe_up{probe=watermarks}"] != 1 ||
		s["streamforge_eventtime_streams{stage="+acfg.StateStage+",state=all}"] < 1 {
		t.Fatalf("aggregator metrics vs status %v: %v", st, pick(s, "aggregator_", "outbox_", "probe_", "eventtime", "window_state"))
	}
	// sink
	waitMetric(t, scfg.AdminAddr, lagKey(scfg.Consumer.Group, topics.Aggregate), func(v float64, ok bool) bool { return ok && v == 0 })
	st = status(scfg.AdminAddr)
	s, names, values = scrape(t, scfg.AdminAddr)
	checkLabels(t, "sink", names, values, forbidden...)
	if s["streamforge_sink_revisions_total{outcome=inserted}"] != float64(st["inserted"]) || st["inserted"] < 1 ||
		s["streamforge_sink_records_received_total"] != float64(st["records"]) ||
		s["streamforge_consumer_batch_records{group="+scfg.Consumer.Group+"}_count"] < 1 {
		t.Fatalf("sink metrics vs status %v: %v", st, pick(s, "sink_", "consumer_batch"))
	}
	// query: 2 backends x (timeseries + windows), all 200.
	s, names, values = scrape(t, queryAdmin)
	checkLabels(t, "query", names, values, forbidden...)
	families := map[string]bool{}
	for _, addr := range []string{ingestAdmin, pcfg.AdminAddr, acfg.AdminAddr, scfg.AdminAddr, queryAdmin} {
		all, _, _ := scrape(t, addr)
		for k := range all {
			name, _, _ := strings.Cut(k, "{")
			families[strings.TrimSuffix(name, "_count")] = true
		}
	}
	checkMetricsDocumented(t, families)
	if s["streamforge_http_requests_total{code=200,route=GET /v1/analytics/timeseries,server=query}"] != 2 ||
		s["streamforge_http_requests_total{code=200,route=GET /v1/analytics/windows,server=query}"] != 2 ||
		s["streamforge_query_requests_total{result=ok}"] != 4 {
		t.Fatalf("query metrics: %v", pick(s, "http_requests", "query_"))
	}
}

// pick returns the samples whose names contain any of the parts (for
// failure messages).
func pick(s map[string]float64, parts ...string) map[string]float64 {
	out := map[string]float64{}
	for k, v := range s {
		for _, p := range parts {
			if strings.Contains(k, p) {
				out[k] = v
			}
		}
	}
	return out
}
