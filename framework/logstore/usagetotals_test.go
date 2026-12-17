package logstore

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// newUsageSQLiteStore returns a SQLite store the usage reads accept, which they refuse outside tests. The
// store closes when the test ends, after the cleanups registered later, such as those joining a worker.
func newUsageSQLiteStore(t *testing.T) *RDBLogStore {
	t.Helper()
	AllowSQLiteUsageReads = true
	t.Cleanup(func() { AllowSQLiteUsageReads = false })
	store := newTestSQLiteStore(t)
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	return store
}

// usageTestStores returns the stores the usage cursor runs on: SQLite always, and PostgreSQL when the test
// database is reachable.
func usageTestStores(t *testing.T) map[string]*RDBLogStore {
	t.Helper()
	stores := map[string]*RDBLogStore{"sqlite": newUsageSQLiteStore(t)}
	if db := trySetupPostgresDB(t); db != nil {
		for _, table := range []string{"mcp_tool_logs", "relay_logs", "agent_logs", "async_jobs", "webhook_deliveries", "logs"} {
			require.NoError(t, db.Exec("DROP TABLE IF EXISTS "+table+" CASCADE").Error)
		}
		require.NoError(t, db.Exec("CREATE TABLE IF NOT EXISTS migrations (id VARCHAR(255) PRIMARY KEY)").Error)
		require.NoError(t, db.Exec("DELETE FROM migrations").Error)
		require.NoError(t, triggerMigrations(context.Background(), db, testLogger{}))
		buildUsageIndexes(t, db)
		stores["postgres"] = &RDBLogStore{db: db, logger: testLogger{}}
	}
	return stores
}

// buildUsageIndexes builds the inc_number indexes the usage sync requires, from the same statements the
// background builder runs after boot.
func buildUsageIndexes(t *testing.T, db *gorm.DB) {
	t.Helper()
	built := 0
	for _, idx := range performanceIndexes {
		for _, name := range usageIndexes {
			if idx.name == name {
				require.NoError(t, db.Exec(idx.sql).Error)
				built++
			}
		}
	}
	require.Len(t, usageIndexes, built, "every index the sync checks is in performanceIndexes")
}

// usageRows builds and writes rows of the three tables the sync reads, all naming budget b1 and rate limit r1.
type usageRows struct {
	t     *testing.T
	store *RDBLogStore
}

// log writes an inference row.
func (u usageRows) log(id string, when time.Time, status string, cost float64, tokens int, metadata map[string]any) {
	u.t.Helper()
	require.NoError(u.t, u.store.Create(context.Background(), &Log{
		ID: id, Timestamp: when, Object: "chat.completion", Provider: "openai", Model: "m", Status: status,
		Cost: &cost, TotalTokens: tokens, BudgetIDsParsed: []string{"b1"}, RateLimitIDsParsed: []string{"r1"}, MetadataParsed: metadata,
	}))
}

// marked writes an inference row with the usage sync's markers and the caller metadata given, which may try
// to set them too.
func (u usageRows) marked(id string, when time.Time, cost float64, tokens int, skipRequests, skipTokens bool, metadata map[string]any) {
	u.t.Helper()
	require.NoError(u.t, u.store.Create(context.Background(), &Log{
		ID: id, Timestamp: when, Object: "chat.completion", Provider: "openai", Model: "m", Status: "success",
		Cost: &cost, TotalTokens: tokens, BudgetIDsParsed: []string{"b1"}, RateLimitIDsParsed: []string{"r1"},
		MetadataParsed: metadata, GovernanceSkipRequests: skipRequests, GovernanceSkipTokens: skipTokens,
	}))
}

// mcp writes a tool call row.
func (u usageRows) mcp(id string, when time.Time, status string, cost float64) {
	u.t.Helper()
	budgets, limits := `["b1"]`, `["r1"]`
	require.NoError(u.t, u.store.CreateMCPToolLog(context.Background(), &MCPToolLog{
		ID: id, Timestamp: when, ToolName: "t", ServerLabel: "s", Status: status, Cost: &cost, BudgetIDs: &budgets, RateLimitIDs: &limits, CreatedAt: when,
	}))
}

// relay writes a relay row of the given kind.
func (u usageRows) relay(id string, when time.Time, kind, status string, cost float64) {
	u.t.Helper()
	budgets, limits := `["b1"]`, `["r1"]`
	_, err := u.store.BatchCreateRelayLogsIfNotExists(context.Background(), []*RelayLog{{
		ID: id, RequestID: id, Timestamp: when, RelayName: "docs", Kind: kind, Status: status, Cost: &cost, BudgetIDs: &budgets, RateLimitIDs: &limits,
	}})
	require.NoError(u.t, err)
}

// counters lists b1 and r1's two windows, all starting at since.
func usageTestCounters(since time.Time) []UsageCounter {
	return []UsageCounter{
		{Kind: UsageBudget, ID: "b1", Since: since},
		{Kind: UsageRateLimitTokens, ID: "r1", Since: since},
		{Kind: UsageRateLimitRequests, ID: "r1", Since: since},
	}
}

// requireTotals checks what the totals hold for b1 and r1.
func requireTotals(t *testing.T, totals *UsageTotals, cost float64, tokens, requests int64, msg string) {
	t.Helper()
	got, _, ok := totals.Value(UsageBudget, "b1")
	require.True(t, ok)
	require.InDelta(t, cost, got, 1e-9, msg+": cost")
	got, _, _ = totals.Value(UsageRateLimitTokens, "r1")
	require.Equal(t, float64(tokens), got, msg+": tokens")
	got, _, _ = totals.Value(UsageRateLimitRequests, "r1")
	require.Equal(t, float64(requests), got, msg+": requests")
}

// TestUsageTotalsChunkedCatchUpAndTailAdvance checks that a catch-up that needs many chunks counts every row
// once, and that a later catch-up reads only the rows since, including a row whose timestamp is older than
// rows already read, as a request that started early but was logged late has.
func TestUsageTotalsChunkedCatchUpAndTailAdvance(t *testing.T) {
	old := UsageChunkSpan
	UsageChunkSpan = 7
	t.Cleanup(func() { UsageChunkSpan = old })
	now := time.Now().UTC()
	since := now.Add(-48 * time.Hour)
	for name, store := range usageTestStores(t) {
		t.Run(name, func(t *testing.T) {
			rows := usageRows{t, store}
			for i := 0; i < 40; i++ {
				rows.log(fmt.Sprintf("l%d", i), now.Add(-time.Hour), "success", 0.5, 10, nil)
			}
			for i := 0; i < 15; i++ {
				rows.mcp(fmt.Sprintf("m%d", i), now.Add(-time.Hour), "success", 0.25)
			}
			totals := NewUsageTotals(store, usageTestCounters(since))
			_, err := totals.CatchUp(context.Background())
			require.NoError(t, err)
			require.EqualValues(t, 55, totals.Rows())
			requireTotals(t, totals, 40*0.5+15*0.25, 400, 55, "first catch-up")

			lag, err := totals.Lag(context.Background())
			require.NoError(t, err)
			require.Zero(t, lag)

			// A row that started two hours ago and was logged now, and two new rows.
			rows.log("late", now.Add(-2*time.Hour), "success", 1, 5, nil)
			rows.log("new1", now, "success", 1, 5, nil)
			rows.mcp("newm", now, "success", 1)
			lag, err = totals.Lag(context.Background())
			require.NoError(t, err)
			require.EqualValues(t, 3, lag)
			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			require.EqualValues(t, 58, totals.Rows(), "the second catch-up reads only the tail")
			requireTotals(t, totals, 40*0.5+15*0.25+3, 410, 58, "after the tail")

			// A catch-up with nothing new changes nothing.
			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			require.EqualValues(t, 58, totals.Rows())
			requireTotals(t, totals, 40*0.5+15*0.25+3, 410, 58, "idle catch-up")
		})
	}
}

// TestUsageTotalsProcessingRowsBecomeFinal checks that a row read while processing counts nothing, is read
// again on every catch-up, and counts exactly once when it completes, even though its insert-order number is
// below the cut the completion happened after.
func TestUsageTotalsProcessingRowsBecomeFinal(t *testing.T) {
	now := time.Now().UTC()
	for name, store := range usageTestStores(t) {
		t.Run(name, func(t *testing.T) {
			rows := usageRows{t, store}
			rows.log("done", now.Add(-time.Minute), "success", 1, 10, nil)
			rows.log("slow", now.Add(-time.Minute), "processing", 0, 0, nil)
			rows.relay("rprocessing", now.Add(-time.Minute), RelayLogKindCall, "processing", 0)
			totals := NewUsageTotals(store, usageTestCounters(now.Add(-24*time.Hour)))

			_, err := totals.CatchUp(context.Background())
			require.NoError(t, err)
			requireTotals(t, totals, 1, 10, 1, "processing rows count nothing")

			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			requireTotals(t, totals, 1, 10, 1, "still nothing")

			cost := 2.0
			require.NoError(t, store.db.Exec("UPDATE logs SET status = 'success', cost = ?, total_tokens = 20 WHERE id = 'slow'", cost).Error)
			require.NoError(t, store.db.Exec("UPDATE relay_logs SET status = 'success', cost = 3 WHERE id = 'rprocessing'").Error)
			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			requireTotals(t, totals, 1+2+3, 30, 3, "both completed")

			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			requireTotals(t, totals, 6, 30, 3, "a completed row is not counted twice")
		})
	}
}

// TestUsageTotalsWindowsAndRetire checks that a row counts for a counter only inside the counter's own
// window, that a counter that is not followed gets nothing, and that a retired counter stops counting.
func TestUsageTotalsWindowsAndRetire(t *testing.T) {
	now := time.Now().UTC()
	for name, store := range usageTestStores(t) {
		t.Run(name, func(t *testing.T) {
			rows := usageRows{t, store}
			rows.log("before", now.Add(-30*time.Hour), "success", 1, 10, nil)
			rows.log("inside", now.Add(-10*time.Hour), "success", 2, 20, nil)
			totals := NewUsageTotals(store, []UsageCounter{
				{Kind: UsageBudget, ID: "b1", Since: now.Add(-48 * time.Hour)},
				{Kind: UsageRateLimitTokens, ID: "r1", Since: now.Add(-24 * time.Hour)},
				// r1's request window is not followed: it is shorter than a day, so the sync leaves it.
			})
			_, err := totals.CatchUp(context.Background())
			require.NoError(t, err)
			cost, _, _ := totals.Value(UsageBudget, "b1")
			require.InDelta(t, 3.0, cost, 1e-9, "the budget window holds both rows")
			tokens, _, _ := totals.Value(UsageRateLimitTokens, "r1")
			require.EqualValues(t, 20, tokens, "the token window holds the row inside it only")
			_, _, ok := totals.Value(UsageRateLimitRequests, "r1")
			require.False(t, ok, "an unfollowed counter has no total")

			totals.Retire(UsageBudget, "b1")
			rows.log("later", now, "success", 5, 5, nil)
			_, err = totals.CatchUp(context.Background())
			require.NoError(t, err)
			_, _, ok = totals.Value(UsageBudget, "b1")
			require.False(t, ok, "a retired counter is gone")
			tokens, _, _ = totals.Value(UsageRateLimitTokens, "r1")
			require.EqualValues(t, 25, tokens)
		})
	}
}

// TestUsageTotalsZeroSinceIsUnbounded checks that a counter with a zero Since counts every row, in whichever
// order it is listed next to a counter with a window, and that the windowed counter keeps its own start.
func TestUsageTotalsZeroSinceIsUnbounded(t *testing.T) {
	now := time.Now().UTC()
	unbounded := UsageCounter{Kind: UsageBudget, ID: "b1"}
	windowed := UsageCounter{Kind: UsageRateLimitTokens, ID: "r1", Since: now.Add(-10 * time.Hour)}
	orders := map[string][]UsageCounter{
		"unbounded first": {unbounded, windowed},
		"unbounded last":  {windowed, unbounded},
	}
	for name, store := range usageTestStores(t) {
		rows := usageRows{t, store}
		rows.log("old", now.Add(-100*time.Hour), "success", 1, 10, nil)
		rows.log("recent", now.Add(-time.Hour), "success", 2, 20, nil)
		for order, counters := range orders {
			t.Run(name+"/"+order, func(t *testing.T) {
				totals := NewUsageTotals(store, counters)
				_, err := totals.CatchUp(context.Background())
				require.NoError(t, err)
				cost, since, _ := totals.Value(UsageBudget, "b1")
				require.InDelta(t, 3.0, cost, 1e-9, "the unbounded budget counts the old row too")
				require.True(t, since.IsZero(), "an unbounded window reports a zero start")
				tokens, since, _ := totals.Value(UsageRateLimitTokens, "r1")
				require.EqualValues(t, 20, tokens, "the windowed counter counts the row inside its window only")
				require.True(t, since.Equal(windowed.Since))
			})
		}
	}
}

// TestUsageReadsRefuseSQLiteByDefault checks that without the test switch both entry points of the usage
// sync refuse SQLite, which can hand a deleted row's number to a new row.
func TestUsageReadsRefuseSQLiteByDefault(t *testing.T) {
	store := newTestSQLiteStore(t)
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	require.False(t, AllowSQLiteUsageReads)
	require.ErrorIs(t, store.CheckUsageIndexes(context.Background()), ErrUsageCutUnsupported)
	_, err := store.GetUsageCut(context.Background())
	require.ErrorIs(t, err, ErrUsageCutUnsupported)
}

// TestUsageReadsNameAMissingSequence checks that on PostgreSQL a log table whose inc_number owns no sequence
// is reported as such, at the startup check and at the cut, and not as an unsupported store.
func TestUsageReadsNameAMissingSequence(t *testing.T) {
	store := usageTestStores(t)["postgres"]
	if store == nil {
		t.Skip("PostgreSQL is not reachable")
	}
	// The sequence is renamed and moved above the current time before it loses its owner, so a repair that
	// made a new sequence under the usual name would hand out numbers it already gave.
	const high = int64(1) << 60
	// A failure before the repair owns the sequence again would leave it behind and break the rename on the
	// next run, so the cleanup drops the table, which the column default ties to the sequence, then the
	// sequence. The next fixture creates the table again.
	t.Cleanup(func() {
		for _, statement := range []string{"DROP TABLE IF EXISTS relay_logs CASCADE", "DROP SEQUENCE IF EXISTS relay_logs_renamed_seq"} {
			if err := store.db.Exec(statement).Error; err != nil {
				t.Errorf("%s: %v", statement, err)
			}
		}
	})
	for _, statement := range []string{
		"ALTER SEQUENCE relay_logs_inc_number_seq RENAME TO relay_logs_renamed_seq",
		fmt.Sprintf("SELECT setval('relay_logs_renamed_seq', %d)", high),
		"ALTER SEQUENCE relay_logs_renamed_seq OWNED BY NONE",
	} {
		require.NoError(t, store.db.Exec(statement).Error, statement)
	}
	err := store.CheckUsageIndexes(context.Background())
	require.ErrorIs(t, err, ErrUsageSequenceMissing)
	require.ErrorContains(t, err, "relay_logs")
	_, err = store.GetUsageCut(context.Background())
	require.ErrorIs(t, err, ErrUsageSequenceMissing)
	require.NotErrorIs(t, err, ErrUsageCutUnsupported)

	// The repair the message gives takes the sequence the column default names, owns it again and keeps it
	// where it was, since it is above the current time.
	var columnDefault string
	require.NoError(t, store.db.Raw("SELECT column_default FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'relay_logs' AND column_name = 'inc_number'").Scan(&columnDefault).Error)
	_, sequence, _ := strings.Cut(columnDefault, "nextval('")
	sequence, _, _ = strings.Cut(sequence, "'")
	require.Equal(t, "relay_logs_renamed_seq", sequence)
	for _, statement := range []string{
		"CREATE SEQUENCE IF NOT EXISTS relay_logs_inc_number_seq",
		"ALTER SEQUENCE relay_logs_inc_number_seq CACHE 1 INCREMENT BY 1 NO CYCLE OWNED BY relay_logs.inc_number",
		"SELECT setval('relay_logs_inc_number_seq', GREATEST(last_value, (SELECT COALESCE(max(inc_number), 0) FROM relay_logs), (extract(epoch FROM now()) * 1000000)::bigint)) FROM relay_logs_inc_number_seq",
		"ALTER TABLE relay_logs ALTER COLUMN inc_number SET DEFAULT nextval('relay_logs_inc_number_seq')",
	} {
		statement = strings.ReplaceAll(statement, "relay_logs_inc_number_seq", sequence)
		require.NoError(t, store.db.Exec(statement).Error, statement)
	}
	require.NoError(t, store.CheckUsageIndexes(context.Background()))
	cut, err := store.GetUsageCut(context.Background())
	require.NoError(t, err)
	require.Equal(t, high, cut.Seq["relay_logs"], "the repair kept the sequence where it was")

	// A column that still owns its sequence but lost its default would leave new rows unnumbered.
	require.NoError(t, store.db.Exec("ALTER TABLE relay_logs ALTER COLUMN inc_number DROP DEFAULT").Error)
	err = store.CheckUsageIndexes(context.Background())
	require.ErrorIs(t, err, ErrUsageSequenceNotDefault)
	require.ErrorIs(t, err, ErrUsageSequenceMissing, "callers that handle a missing sequence handle this too")
	require.ErrorContains(t, err, "relay_logs_renamed_seq")

	// A default that takes numbers from another table's sequence gets the same error, naming the sequence
	// the table owns, and a repair that leaves the other sequence alone.
	require.NoError(t, store.db.Exec("ALTER TABLE relay_logs ALTER COLUMN inc_number SET DEFAULT nextval('logs_inc_number_seq')").Error)
	err = store.CheckUsageIndexes(context.Background())
	require.ErrorIs(t, err, ErrUsageSequenceNotDefault)
	require.ErrorContains(t, err, "relay_logs_renamed_seq)")
	require.ErrorContains(t, err, "Leave any other sequence the old default named as it is")
	require.NoError(t, store.db.Exec("ALTER TABLE relay_logs ALTER COLUMN inc_number SET DEFAULT nextval('relay_logs_renamed_seq')").Error)
	require.NoError(t, store.CheckUsageIndexes(context.Background()))
}

// sinceRecorder records the time floor every read is given.
type sinceRecorder struct {
	UsageCutReader
	floors []time.Time
}

// ReadUnnumberedUsageRows records since and reads through.
func (r *sinceRecorder) ReadUnnumberedUsageRows(ctx context.Context, table string, since time.Time) ([]UsageRow, error) {
	r.floors = append(r.floors, since)
	return r.UsageCutReader.ReadUnnumberedUsageRows(ctx, table, since)
}

// ReadUsageRows records since and reads through.
func (r *sinceRecorder) ReadUsageRows(ctx context.Context, table string, after, upTo int64, since time.Time) ([]UsageRow, int64, error) {
	r.floors = append(r.floors, since)
	return r.UsageCutReader.ReadUsageRows(ctx, table, after, upTo, since)
}

// TestUsageTotalsFloorFollowsTheFinalWindows checks that a counter listed twice bounds the reads by the window
// it keeps: an earlier unbounded entry replaced by a day's window does not make the reads unbounded.
func TestUsageTotalsFloorFollowsTheFinalWindows(t *testing.T) {
	now := time.Now().UTC()
	store := newUsageSQLiteStore(t)
	usageRows{t, store}.log("recent", now.Add(-time.Hour), "success", 1, 10, nil)
	day := now.Add(-24 * time.Hour)
	reader := &sinceRecorder{UsageCutReader: store}
	totals := NewUsageTotals(reader, []UsageCounter{
		{Kind: UsageBudget, ID: "b1"},
		{Kind: UsageBudget, ID: "b1", Since: day},
	})
	_, err := totals.CatchUp(context.Background())
	require.NoError(t, err)
	require.NotEmpty(t, reader.floors)
	for _, floor := range reader.floors {
		require.True(t, floor.Equal(day), "a read was bounded by %v, not the counter's final window", floor)
	}
	cost, since, _ := totals.Value(UsageBudget, "b1")
	require.InDelta(t, 1.0, cost, 1e-9)
	require.True(t, since.Equal(day))
}

// TestUsageTotalsRulesPerTable checks the rules of each table: failed tool calls are charged nothing, a
// relay reply counts a request whatever its status, a job settlement row adds cost and no request, and an
// inference row counts tokens on every status but a request on success only, minus the rows marked as
// already counted.
func TestUsageTotalsRulesPerTable(t *testing.T) {
	now := time.Now().UTC()
	for name, store := range usageTestStores(t) {
		t.Run(name, func(t *testing.T) {
			rows := usageRows{t, store}
			rows.log("ok", now, "success", 1, 100, nil)
			rows.log("billed failure", now, "error", 0.5, 40, nil)
			// A label or virtual key metadata can neither set a marker nor clear one.
			rows.marked("settlement", now, 2, 50, true, false, map[string]any{MetadataSkipRequests: false, "team": "a"})
			rows.marked("stored run read", now, 0, 70, false, true, map[string]any{MetadataSkipTokens: "false"})
			rows.marked("labelled", now, 0.3, 30, false, false, map[string]any{MetadataSkipRequests: true, MetadataSkipTokens: true})
			rows.mcp("tool ok", now, "success", 0.1)
			rows.mcp("tool failed", now, "error", 0)
			rows.relay("reply ok", now, RelayLogKindCall, "success", 0.2)
			rows.relay("reply failed", now, RelayLogKindCall, "error", 0)
			rows.relay("job settlement", now, "job", "success", 0.4)
			totals := NewUsageTotals(store, usageTestCounters(now.Add(-24*time.Hour)))
			_, err := totals.CatchUp(context.Background())
			require.NoError(t, err)
			// Requests: ok, stored run read, labelled (success rows), tool ok, both relay replies. The billed
			// failure and the failed tool call are no requests, the settlement row is marked, the job row is no
			// reply. The labelled row's own keys do not mark it.
			requireTotals(t, totals, 1+0.5+2+0+0.3+0.1+0+0.2+0+0.4, 100+40+50+30, 3+1+2, "per table")

			// The log API shows the caller's metadata without the markers, which the row still carries.
			settlement, err := store.FindByID(context.Background(), "settlement")
			require.NoError(t, err)
			require.Equal(t, map[string]any{"team": "a"}, settlement.MetadataParsed)
			require.True(t, settlement.GovernanceSkipRequests)
			require.False(t, settlement.GovernanceSkipTokens)
			labelled, err := store.FindByID(context.Background(), "labelled")
			require.NoError(t, err)
			require.Empty(t, labelled.MetadataParsed)
			require.False(t, labelled.GovernanceSkipRequests)
			require.False(t, labelled.GovernanceSkipTokens)
		})
	}
}

// TestUsageTotalsDeletedProcessingRow checks that a processing row the log cleaner deleted stops being waited for
// once it has been missing for longer than the late window and skew, which the test sets to zero.
func TestUsageTotalsDeletedProcessingRow(t *testing.T) {
	oldWindow, oldSkew := ClickHouseLateWindow, ClickHouseMaxClockSkew
	ClickHouseLateWindow, ClickHouseMaxClockSkew = 0, 0
	t.Cleanup(func() { ClickHouseLateWindow, ClickHouseMaxClockSkew = oldWindow, oldSkew })
	now := time.Now().UTC()
	store := newUsageSQLiteStore(t)
	rows := usageRows{t, store}
	rows.log("gone", now, "processing", 0, 0, nil)
	totals := NewUsageTotals(store, usageTestCounters(now.Add(-24*time.Hour)))
	_, err := totals.CatchUp(context.Background())
	require.NoError(t, err)
	require.Len(t, totals.processing["logs"], 1)
	require.NoError(t, store.db.Exec("DELETE FROM logs WHERE id = 'gone'").Error)
	_, err = totals.CatchUp(context.Background())
	require.NoError(t, err)
	require.Len(t, totals.processing["logs"], 1, "the first catch-up that misses the row only notes when")
	_, err = totals.CatchUp(context.Background())
	require.NoError(t, err)
	require.Empty(t, totals.processing["logs"])
}

// laggingReplicaReader is a store whose reads by id miss every row while hide is set, as a ClickHouse replica
// that has not received them yet does.
type laggingReplicaReader struct {
	*RDBLogStore
	hide bool
}

// ReadUsageRowsByID returns nothing while hide is set, and the store's rows otherwise.
func (r *laggingReplicaReader) ReadUsageRowsByID(ctx context.Context, table string, ids []string) ([]UsageRow, error) {
	if r.hide {
		return nil, nil
	}
	return r.RDBLogStore.ReadUsageRowsByID(ctx, table, ids)
}

// TestUsageTotalsProcessingRowMissingFromAReplica checks that a processing row a read by id misses stays pending
// within the late window, and counts once when a later read returns it final.
func TestUsageTotalsProcessingRowMissingFromAReplica(t *testing.T) {
	now := time.Now().UTC()
	store := newUsageSQLiteStore(t)
	rows := usageRows{t, store}
	rows.log("lagging", now, "processing", 0, 0, nil)
	reader := &laggingReplicaReader{RDBLogStore: store}
	totals := NewUsageTotals(reader, usageTestCounters(now.Add(-24*time.Hour)))
	_, err := totals.CatchUp(context.Background())
	require.NoError(t, err)
	require.NoError(t, store.db.Exec("UPDATE logs SET status = 'success', cost = 2 WHERE id = 'lagging'").Error)

	reader.hide = true
	for range 2 {
		_, err = totals.CatchUp(context.Background())
		require.NoError(t, err)
		require.Len(t, totals.processing["logs"], 1, "the missing row stays pending within the window")
	}
	reader.hide = false
	_, err = totals.CatchUp(context.Background())
	require.NoError(t, err)
	require.Empty(t, totals.processing["logs"])
	got, _, ok := totals.Value(UsageBudget, "b1")
	require.True(t, ok)
	require.InDelta(t, 2, got, 1e-9, "the row counts once it is read final")
}

// BenchmarkUsageTotalsMemory measures what the coordinator holds for a run: the totals of 100k counters with
// IDs as long as the ones governance generates (a prefix and a UUID). It reports the heap each counter adds,
// so the memory of a run over N counters is N times that, plus the planning list the caller keeps.
func BenchmarkUsageTotalsMemory(b *testing.B) {
	const counters = 100_000
	since := time.Now().Add(-48 * time.Hour)
	// HeapAlloc can drop between the two reads, so the deltas are signed, and their mean over every iteration
	// is reported once.
	var retained int64
	for i := 0; i < b.N; i++ {
		list := make([]UsageCounter, counters)
		for n := range list {
			// A fresh string per counter, as the planner builds them from the config store.
			list[n] = UsageCounter{Kind: UsageKind(n % 3), ID: fmt.Sprintf("budget-%08x-%04x-%04x-%04x-%012x", n, n%65536, n%4096, n%255, n), Since: since}
		}
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		totals := NewUsageTotals(nil, list)
		runtime.GC()
		runtime.ReadMemStats(&after)
		retained += int64(after.HeapAlloc) - int64(before.HeapAlloc)
		runtime.KeepAlive(totals)
		runtime.KeepAlive(list)
	}
	b.ReportMetric(float64(retained)/float64(b.N)/counters, "bytes/counter")
}

// gatedReader holds ReadUsageRows before its second chunk until released, so a test can look at the totals
// while a CatchUp is still running.
type gatedReader struct {
	UsageCutReader
	reads   int
	atChunk chan struct{}
	release chan struct{}
}

// ReadUsageRows reads a chunk, except that it tells the test and waits before the second one, when the
// first is already counted. The wait ends early when ctx does.
func (g *gatedReader) ReadUsageRows(ctx context.Context, table string, after, upTo int64, since time.Time) ([]UsageRow, int64, error) {
	g.reads++
	if g.reads == 2 {
		close(g.atChunk)
		select {
		case <-g.release:
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	return g.UsageCutReader.ReadUsageRows(ctx, table, after, upTo, since)
}

// catchUpToSecondChunk starts a CatchUp over the gated reader and returns once it waits before its second
// chunk, with the channel its result arrives on. The test's cleanup cancels the CatchUp and waits for it, so
// a failed assertion leaves no worker behind.
func catchUpToSecondChunk(t *testing.T, totals *UsageTotals, reader *gatedReader) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		_, err := totals.CatchUp(ctx)
		done <- err
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			t.Error("CatchUp ignored the cancellation of its context")
		}
	})
	select {
	case <-reader.atChunk:
	case err := <-done:
		t.Fatalf("CatchUp returned before its second chunk: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("CatchUp never reached its second chunk")
	}
	return done
}

// catchUpResult waits for the result of a CatchUp started by catchUpToSecondChunk. A CatchUp that does not
// return in time fails the test, and the cleanup of catchUpToSecondChunk cancels and joins it.
func catchUpResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("CatchUp did not return after its second chunk was released")
		return nil
	}
}

// TestUsageTotalsReportsProgressDuringACatchUp checks that the rows passed are visible
// while a CatchUp is still reading, which is what lets the status move during the first long read.
func TestUsageTotalsReportsProgressDuringACatchUp(t *testing.T) {
	old := UsageChunkSpan
	UsageChunkSpan = 10
	t.Cleanup(func() { UsageChunkSpan = old })
	now := time.Now().UTC()
	store := newUsageSQLiteStore(t)
	rows := usageRows{t, store}
	for i := 0; i < 50; i++ {
		rows.log(fmt.Sprintf("l%d", i), now.Add(-time.Hour), "success", 0.5, 10, nil)
	}
	reader := &gatedReader{UsageCutReader: store, atChunk: make(chan struct{}), release: make(chan struct{})}
	totals := NewUsageTotals(reader, usageTestCounters(now.Add(-48*time.Hour)))
	done := catchUpToSecondChunk(t, totals, reader)
	require.EqualValues(t, 10, totals.Rows(), "its rows are counted before the CatchUp returns")
	close(reader.release)
	require.NoError(t, catchUpResult(t, done))
	require.EqualValues(t, 50, totals.Rows())
}

// TestUsageTotalsCountsRowsThatNameNoCounter checks the progress is in rows passed, not in rows that count
// for a counter: a range of rows that name nothing still moves it, so a long read over such logs does not
// look stuck. The read crosses that range in one step (see ReadUsageRows), and progress moves by all of it.
func TestUsageTotalsCountsRowsThatNameNoCounter(t *testing.T) {
	old := UsageChunkSpan
	UsageChunkSpan = 10
	t.Cleanup(func() { UsageChunkSpan = old })
	now := time.Now().UTC()
	store := newUsageSQLiteStore(t)
	for i := 0; i < 50; i++ {
		cost := 0.5
		require.NoError(t, store.Create(context.Background(), &Log{
			ID: fmt.Sprintf("plain%d", i), Timestamp: now.Add(-time.Hour), Object: "chat.completion", Provider: "openai", Model: "m", Status: "success", Cost: &cost, TotalTokens: 10,
		}))
	}
	totals := NewUsageTotals(store, usageTestCounters(now.Add(-48*time.Hour)))
	_, err := totals.CatchUp(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 50, totals.Rows(), "the rows passed are counted though none names a counter")
	requireTotals(t, totals, 0, 0, 0, "nothing counts")
}

// slowReader makes every chunk query take a fixed time.
type slowReader struct {
	UsageCutReader
	delay time.Duration
}

// ReadUsageRows reads a chunk after the delay.
func (s slowReader) ReadUsageRows(ctx context.Context, table string, after, upTo int64, since time.Time) ([]UsageRow, int64, error) {
	time.Sleep(s.delay)
	return s.UsageCutReader.ReadUsageRows(ctx, table, after, upTo, since)
}

// TestUsageTotalsPacedCatchUpRestsAfterEachChunk checks that a paced CatchUp rests once after each chunk, for
// at least as long as the chunk's query took, and an unpaced one never rests.
func TestUsageTotalsPacedCatchUpRestsAfterEachChunk(t *testing.T) {
	old := UsageChunkSpan
	UsageChunkSpan = 10
	t.Cleanup(func() { UsageChunkSpan = old })
	now := time.Now().UTC()
	store := newUsageSQLiteStore(t)
	rows := usageRows{t, store}
	for i := 0; i < 50; i++ {
		rows.log(fmt.Sprintf("l%d", i), now.Add(-time.Hour), "success", 0.5, 10, nil)
	}
	var rests []time.Duration
	oldWait := paceWait
	paceWait = func(_ context.Context, d time.Duration) { rests = append(rests, d) }
	t.Cleanup(func() { paceWait = oldWait })
	const delay = 5 * time.Millisecond
	catchUp := func(paced bool) {
		rests = nil
		totals := NewUsageTotals(slowReader{store, delay}, usageTestCounters(now.Add(-48*time.Hour)))
		totals.SetPaced(paced)
		_, err := totals.CatchUp(context.Background())
		require.NoError(t, err)
	}
	catchUp(false)
	require.Empty(t, rests, "an unpaced CatchUp never rests")
	catchUp(true)
	require.Len(t, rests, 5, "one rest after each of the five chunks")
	for _, rest := range rests {
		require.GreaterOrEqual(t, rest, delay, "a rest lasts at least as long as its chunk's query")
	}
}

// flakyUnnumberedReader returns one unnumbered row for logs and fails the first unnumbered read of
// mcp_tool_logs, as a transient database error would.
type flakyUnnumberedReader struct {
	UsageCutReader
	failed bool
}

// ReadUnnumberedUsageRows fails once on mcp_tool_logs and otherwise returns the fixed rows.
func (f *flakyUnnumberedReader) ReadUnnumberedUsageRows(_ context.Context, table string, _ time.Time) ([]UsageRow, error) {
	switch table {
	case "logs":
		return []UsageRow{{Table: table, ID: "legacy", Timestamp: time.Now(), Cost: 1, Tokens: 10, Requests: 1, BudgetIDs: []string{"b1"}, RateLimitIDs: []string{"r1"}}}, nil
	case "mcp_tool_logs":
		if !f.failed {
			f.failed = true
			return nil, fmt.Errorf("transient read error")
		}
	}
	return nil, nil
}

// TestUsageTotalsRetriedCatchUpCountsUnnumberedRowsOnce checks that a CatchUp whose unnumbered read fails on
// a later table adds nothing, so the retry counts the earlier table's rows once.
func TestUsageTotalsRetriedCatchUpCountsUnnumberedRowsOnce(t *testing.T) {
	now := time.Now().UTC()
	reader := &flakyUnnumberedReader{UsageCutReader: newUsageSQLiteStore(t)}
	totals := NewUsageTotals(reader, usageTestCounters(now.Add(-48*time.Hour)))
	_, err := totals.CatchUp(context.Background())
	require.Error(t, err)
	requireTotals(t, totals, 0, 0, 0, "a failed read adds nothing")
	require.Zero(t, totals.Rows())
	_, err = totals.CatchUp(context.Background())
	require.NoError(t, err)
	requireTotals(t, totals, 1, 10, 1, "the retry counts the legacy row once")
	require.EqualValues(t, 1, totals.Rows())
}

// TestReadUnnumberedUsageRowsReadsOnlyTheTimestampRange checks that the rows a migration left without an
// insert-order number are read by timestamp: the rows before the window start and the numbered rows are left
// out, whatever the table holds. It runs on PostgreSQL only, since SQLite numbers every row.
func TestReadUnnumberedUsageRowsReadsOnlyTheTimestampRange(t *testing.T) {
	store := usageTestStores(t)["postgres"]
	if store == nil {
		t.Skip("PostgreSQL is not reachable")
	}
	now := time.Now().UTC().Truncate(time.Second)
	since := now.Add(-48 * time.Hour)
	rows := usageRows{t, store}
	// Rows written before the numbering existed: two inside the window, one before it.
	rows.log("legacy-old", now.Add(-100*time.Hour), "success", 1, 1, nil)
	rows.log("legacy-1", now.Add(-30*time.Hour), "success", 1, 1, nil)
	rows.log("legacy-2", now.Add(-29*time.Hour), "success", 1, 1, nil)
	require.NoError(t, store.db.Exec("UPDATE logs SET inc_number = NULL, created_at = timestamp").Error)
	// Rows written after it, numbered.
	rows.log("numbered-1", now.Add(-time.Hour), "success", 1, 1, nil)
	require.NoError(t, store.db.Exec("UPDATE logs SET created_at = timestamp WHERE id = 'numbered-1'").Error)

	got, err := store.ReadUnnumberedUsageRows(context.Background(), "logs", since)
	require.NoError(t, err)
	ids := make([]string, len(got))
	for i, row := range got {
		ids[i] = row.ID
	}
	require.ElementsMatch(t, []string{"legacy-1", "legacy-2"}, ids)
}

// readCounter counts the chunk reads of the logs table and fails once they pass a limit, so a read that walks a
// gap one chunk at a time fails fast instead of running for days.
type readCounter struct {
	UsageCutReader
	reads int
	limit int
}

// ReadUsageRows counts the logs reads and reads through.
func (r *readCounter) ReadUsageRows(ctx context.Context, table string, after, upTo int64, since time.Time) ([]UsageRow, int64, error) {
	if table == "logs" {
		r.reads++
		if r.reads > r.limit {
			return nil, 0, fmt.Errorf("read %d chunks of logs, more than %d", r.reads, r.limit)
		}
	}
	return r.UsageCutReader.ReadUsageRows(ctx, table, after, upTo, since)
}

// TestUsageTotalsCrossAGapInOneRead checks that a gap of about 1e15 in the insert-order numbers, which a
// sequence moved forward by hand leaves, costs a couple of reads and changes nothing the totals hold.
func TestUsageTotalsCrossAGapInOneRead(t *testing.T) {
	const gap = int64(1_000_000_000_000_000)
	now := time.Now().UTC()
	since := now.Add(-48 * time.Hour)
	for name, store := range usageTestStores(t) {
		t.Run(name, func(t *testing.T) {
			rows := usageRows{t, store}
			rows.log("near", now.Add(-time.Hour), "success", 0.5, 10, nil)
			switch name {
			case "sqlite":
				rows.log("far", now.Add(-time.Hour), "success", 1, 5, nil)
				require.NoError(t, store.db.Exec("UPDATE logs SET rowid = ? WHERE id = ?", gap, "far").Error)
			case "postgres":
				require.NoError(t, store.db.Exec("SELECT setval('logs_inc_number_seq', ?)", gap).Error)
				rows.log("far", now.Add(-time.Hour), "success", 1, 5, nil)
			}
			reader := &readCounter{UsageCutReader: store, limit: 4}
			totals := NewUsageTotals(reader, usageTestCounters(since))
			_, err := totals.CatchUp(context.Background())
			require.NoError(t, err)
			requireTotals(t, totals, 1.5, 15, 2, "across the gap")
			lag, err := totals.Lag(context.Background())
			require.NoError(t, err)
			require.Zero(t, lag, "the read reached the head")
			require.LessOrEqual(t, reader.reads, 3, "the gap costs one read, not one per chunk")
		})
	}
}

// TestUsageTotalsSkipOldRowsInOneRead checks that a run of rows the read skips, here rows older than since and a
// row that names no counter, costs one read after the first empty chunk, not one per UsageChunkSpan numbers.
// It runs on PostgreSQL only: the SQLite read, kept for tests, does not filter by since.
func TestUsageTotalsSkipOldRowsInOneRead(t *testing.T) {
	oldSpan := UsageChunkSpan
	UsageChunkSpan = 2
	t.Cleanup(func() { UsageChunkSpan = oldSpan })
	now := time.Now().UTC()
	since := now.Add(-48 * time.Hour)
	store := usageTestStores(t)["postgres"]
	if store == nil {
		t.Skip("PostgreSQL is not reachable")
	}
	rows := usageRows{t, store}
	for i := range 10 {
		rows.log(fmt.Sprintf("old-%d", i), now.Add(-72*time.Hour), "success", 100, 100, nil)
	}
	require.NoError(t, store.Create(context.Background(), &Log{ID: "unattributed", Timestamp: now.Add(-time.Hour), Object: "chat.completion", Provider: "openai", Model: "m", Status: "success"}))
	rows.log("recent", now.Add(-time.Hour), "success", 1, 5, nil)
	reader := &readCounter{UsageCutReader: store, limit: 3}
	totals := NewUsageTotals(reader, usageTestCounters(since))
	_, err := totals.CatchUp(context.Background())
	require.NoError(t, err)
	requireTotals(t, totals, 1, 5, 1, "only the recent row")
	require.LessOrEqual(t, reader.reads, 3, "the skipped rows cost one read, not one per chunk")
}

// TestLateSweepFloorCoversItsFirstMillisecond checks that every row numbered in the earliest millisecond a
// late sweep reaches is above its floor, whatever the low 22 bits of the row and the cut.
func TestLateSweepFloorCoversItsFirstMillisecond(t *testing.T) {
	reach := (ClickHouseLateWindow + ClickHouseMaxClockSkew).Milliseconds()
	cut := int64(1_000_000)<<22 | 500
	first := int64(1_000_000) - reach
	require.Greater(t, first<<22, lateSweepFloor(cut), "the lowest number of the first millisecond")
	require.Greater(t, first<<22|100, lateSweepFloor(cut), "low bits below the cut's")
	require.LessOrEqual(t, (first-1)<<22|(1<<22-1), lateSweepFloor(cut), "the millisecond before stays out")
}

// scriptedSparseReader is a store with sparse numbers whose cuts the test lists in order. Its only rows are in
// logs, and every read returns all of them in range.
type scriptedSparseReader struct {
	cuts []int64
	rows []UsageRow
}

// CheckUsageIndexes accepts.
func (r *scriptedSparseReader) CheckUsageIndexes(context.Context) error { return nil }

// GetUsageCut returns the next listed cut for every table.
func (r *scriptedSparseReader) GetUsageCut(context.Context) (*UsageCut, error) {
	cut := r.cuts[0]
	r.cuts = r.cuts[1:]
	seq := make(map[string]int64, len(usageSources))
	for _, source := range usageSources {
		seq[source.table] = cut
	}
	return &UsageCut{Seq: seq, Sparse: true}, nil
}

// WaitUsageCut has no writers to wait for.
func (r *scriptedSparseReader) WaitUsageCut(context.Context, *UsageCut) error { return nil }

// ReadUsageRows returns the logs rows numbered above after and up to upTo.
func (r *scriptedSparseReader) ReadUsageRows(_ context.Context, table string, after, upTo int64, _ time.Time) ([]UsageRow, int64, error) {
	var out []UsageRow
	for _, row := range r.rows {
		if table == row.Table && row.Number > after && row.Number <= upTo {
			out = append(out, row)
		}
	}
	return out, upTo, nil
}

// ReadUnnumberedUsageRows has none.
func (r *scriptedSparseReader) ReadUnnumberedUsageRows(context.Context, string, time.Time) ([]UsageRow, error) {
	return nil, nil
}

// ReadUsageRowsByID has none.
func (r *scriptedSparseReader) ReadUsageRowsByID(context.Context, string, []string) ([]UsageRow, error) {
	return nil, nil
}

// CountUsageRows has none.
func (r *scriptedSparseReader) CountUsageRows(context.Context, string, time.Time) (int64, error) {
	return 0, nil
}

// TestUsageTotalsLowerCutDoesNotCountARowTwice checks that a cut up to ClickHouseMaxClockSkew lower than the
// one before it, as a server whose clock is behind gives, does not sweep again a row an earlier sweep let go.
// The numbers are milliseconds of a 30ms window and 5ms skew: cuts at 100, 135 and then 133, and a row at 98.
func TestUsageTotalsLowerCutDoesNotCountARowTwice(t *testing.T) {
	oldWindow, oldSkew := ClickHouseLateWindow, ClickHouseMaxClockSkew
	ClickHouseLateWindow, ClickHouseMaxClockSkew = 30*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { ClickHouseLateWindow, ClickHouseMaxClockSkew = oldWindow, oldSkew })
	now := time.Now().UTC()
	reader := &scriptedSparseReader{
		cuts: []int64{100 << 22, 135 << 22, 133 << 22},
		rows: []UsageRow{{Table: "logs", ID: "row", Timestamp: now.Add(-time.Minute), Cost: 1, Tokens: 10, Requests: 1, BudgetIDs: []string{"b1"}, RateLimitIDs: []string{"r1"}, Number: 98 << 22}},
	}
	totals := NewUsageTotals(reader, usageTestCounters(now.Add(-48*time.Hour)))
	ctx := context.Background()
	for range 3 {
		_, err := totals.CatchUp(ctx)
		require.NoError(t, err)
		_, err = totals.SweepLate(ctx, true)
		require.NoError(t, err)
	}
	requireTotals(t, totals, 1, 10, 1, "the row counts once")
}

// TestPostgresInsertsTakeTheSequenceNumber checks that a row inserted through the store with no number gets one
// from its table's sequence on every numbered table, agent_logs included: the insert leaves inc_number out
// rather than writing NULL.
func TestPostgresInsertsTakeTheSequenceNumber(t *testing.T) {
	store := usageTestStores(t)["postgres"]
	if store == nil {
		t.Skip("PostgreSQL is not reachable")
	}
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, store.Create(ctx, &Log{ID: "fresh-log", Timestamp: now, Object: "chat.completion", Provider: "openai", Model: "m", Status: "success"}))
	require.NoError(t, store.BatchCreateMCPToolLogsIfNotExists(ctx, []*MCPToolLog{{ID: "fresh-tool", Timestamp: now, ToolName: "t", ServerLabel: "s", Status: "success", CreatedAt: now}}))
	_, err := store.BatchCreateRelayLogsIfNotExists(ctx, []*RelayLog{{ID: "fresh-relay", Timestamp: now, RelayName: "r", Status: "success", CreatedAt: now}})
	require.NoError(t, err)
	_, err = store.BatchCreateAgentLogsIfNotExists(ctx, []*AgentLog{{ID: "fresh-agent", Timestamp: now, RecordKind: "request", Status: "success", AgentName: "a", CreatedAt: now}})
	require.NoError(t, err)

	for table, id := range map[string]string{"logs": "fresh-log", "mcp_tool_logs": "fresh-tool", "relay_logs": "fresh-relay", "agent_logs": "fresh-agent"} {
		var number *int64
		require.NoError(t, store.db.Raw("SELECT inc_number FROM "+table+" WHERE id = ?", id).Scan(&number).Error, table)
		require.NotNil(t, number, "%s: the row takes a number from the sequence", table)
	}
}

// TestUsageReadsRefuseASequenceThatCanGoBack checks that the start-of-sync check refuses a sequence that cycles
// or counts down, which can number a new row below a cut, and accepts it again once it counts up.
func TestUsageReadsRefuseASequenceThatCanGoBack(t *testing.T) {
	store := usageTestStores(t)["postgres"]
	if store == nil {
		t.Skip("PostgreSQL is not reachable")
	}
	ctx := context.Background()
	require.NoError(t, store.CheckUsageIndexes(ctx))
	for _, alter := range []string{"CYCLE", "INCREMENT BY -1"} {
		require.NoError(t, store.db.Exec("ALTER SEQUENCE logs_inc_number_seq "+alter).Error)
		err := store.CheckUsageIndexes(ctx)
		require.ErrorIs(t, err, ErrUsageSequenceNotAscending, alter)
		require.ErrorContains(t, err, "logs_inc_number_seq", alter)
		require.NoError(t, store.db.Exec("ALTER SEQUENCE logs_inc_number_seq INCREMENT BY 1 NO CYCLE").Error)
		require.NoError(t, store.CheckUsageIndexes(ctx), alter)
	}
}
