package logstore

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"time"
)

// UsageKind is the kind of counter a usage sync rebuilds. A rate limit has two independent windows, so its
// token window and its request window are two counters.
type UsageKind uint8

const (
	// UsageBudget is a budget's spend.
	UsageBudget UsageKind = iota
	// UsageRateLimitTokens is a rate limit's token window.
	UsageRateLimitTokens
	// UsageRateLimitRequests is a rate limit's request window.
	UsageRateLimitRequests
)

// UsageCounter names one counter the totals follow and the start of its current window. A row counts for a
// counter only when its timestamp is not older than Since.
type UsageCounter struct {
	Kind  UsageKind
	ID    string
	Since time.Time
}

// usageTotal is the running total of one counter.
type usageTotal struct {
	// since is the window start as Unix nanoseconds, or unboundedSince for a window with no start.
	since int64
	value float64
}

// UsageTotals follows the logs for a fixed set of counters and keeps what the logs say each of them is.
//
// It is the coordinator's log cursor. CatchUp moves it to a new cut: it reads, table by table, every row
// numbered above the previous cut up to the new one, in chunks of UsageChunkSpan numbers, and adds each
// row to the counters it names. A row still processing is remembered by id and read again on every later
// CatchUp until it is final, because the request that owns it updates it in place and so its number stays
// below the cut. Between CatchUps the totals do not move, so a batch of counters can be read from them at
// the moment a CatchUp ended.
//
// Memory is one map entry per counter (see BenchmarkUsageTotalsMemory), built once for a run and dropped
// with the value. Retire takes a counter out once its batch is committed.
//
// When paced, CatchUp rests after each chunk for as long as the chunk's query took, so the read never keeps
// one database backend busy all the time; the owner sets it between CatchUps. The rows passed are counted
// atomically because the coordinator's status refresher reads them while a CatchUp is still running. The
// late-row sweep of sparse cuts (see usagelate.go) keeps the windows queued to be read again, the rows read in
// them by id with their numbers, each table's latest window floor, and the window start of each retired
// counter, so usage found late can still be charged to it.
type UsageTotals struct {
	reader     UsageCutReader
	since      time.Time                       // oldest window start of the counters; zero when one is unbounded
	totals     [3]map[string]usageTotal        // per kind, keyed by counter ID
	started    bool                            // the unnumbered rows were read
	after      map[string]int64                // number each table was read up to
	processing map[string]map[string]time.Time // per table, ids of rows still processing when read; see settleProcessing
	paced      bool                            // rest after each chunk (see above)
	rows       atomic.Int64                    // insert-order numbers passed, counted or not

	sweeps    []lateSweep                 // late-sweep windows still to read
	seen      map[string]map[string]int64 // per table, rows the sweeps may read again, with their numbers
	lateFloor map[string]int64            // per table, the latest sweep window floor
	retired   [3]map[string]int64         // per kind, window start of each retired counter
}

// unboundedSince is the stored window start of a counter whose Since is zero: every row is in its window.
const unboundedSince = math.MinInt64

// windowStart turns a stored window start back into the counter's Since, zero for an unbounded window.
func windowStart(since int64) time.Time {
	if since == unboundedSince {
		return time.Time{}
	}
	return time.Unix(0, since)
}

// NewUsageTotals returns totals for counters, read through reader. A counter listed twice keeps its last window.
// A counter with a zero Since has no window start, and then the reads are not bounded by time at all.
func NewUsageTotals(reader UsageCutReader, counters []UsageCounter) *UsageTotals {
	t := &UsageTotals{
		reader:     reader,
		after:      make(map[string]int64, len(usageSources)),
		processing: make(map[string]map[string]time.Time, len(usageSources)),
		seen:       make(map[string]map[string]int64, len(usageSources)),
		lateFloor:  make(map[string]int64, len(usageSources)),
	}
	for kind := range t.totals {
		t.totals[kind] = make(map[string]usageTotal)
		t.retired[kind] = make(map[string]int64)
	}
	for _, counter := range counters {
		since := int64(unboundedSince)
		if !counter.Since.IsZero() {
			since = counter.Since.UnixNano()
		}
		t.totals[counter.Kind][counter.ID] = usageTotal{since: since}
	}
	// The read floor comes from the windows the counters ended up with, after a later entry replaced an
	// earlier one. A zero since reads every row, which an unbounded counter needs.
	floor := int64(math.MaxInt64)
	for kind := range t.totals {
		for _, total := range t.totals[kind] {
			floor = min(floor, total.since)
		}
	}
	if floor != math.MaxInt64 && floor != unboundedSince {
		t.since = time.Unix(0, floor).UTC()
	}
	return t
}

// paceWait rests for d, or until ctx ends. Tests replace it to see the rests a paced CatchUp takes.
var paceWait = func(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// SetPaced turns the pacing of CatchUp on or off. It must not be called while a CatchUp runs. A read that
// sits in a freeze stays unpaced, since the freeze has to be short.
func (t *UsageTotals) SetPaced(paced bool) { t.paced = paced }

// UsageProgress says what a CatchUp read.
type UsageProgress struct {
	// Cut is the insert-order number each table was read up to.
	Cut map[string]int64
}

// CatchUp moves the cursor to a new cut and adds every row up to it. It returns once no row at or below
// the cut is unread. A cut is taken before the rows are read and its writers are waited for, so no row
// with a lower number can still appear.
func (t *UsageTotals) CatchUp(ctx context.Context) (*UsageProgress, error) {
	progress := &UsageProgress{}
	if !t.started {
		// Read every table before adding any of them, so a failed read leaves the totals untouched and a
		// retried CatchUp does not count a table's unnumbered rows twice.
		tables := UsageTables()
		unnumbered := make([][]UsageRow, len(tables))
		for i, table := range tables {
			rows, err := t.reader.ReadUnnumberedUsageRows(ctx, table, t.since)
			if err != nil {
				return nil, err
			}
			unnumbered[i] = rows
		}
		for i, table := range tables {
			t.add(table, unnumbered[i])
			t.rows.Add(int64(len(unnumbered[i])))
		}
		t.started = true
	}
	cut, err := t.reader.GetUsageCut(ctx)
	if err != nil {
		return nil, fmt.Errorf("could not find where the logs end: %w", err)
	}
	if err := t.reader.WaitUsageCut(ctx, cut); err != nil {
		return nil, fmt.Errorf("log writes that were in progress did not finish: %w", err)
	}
	for _, table := range UsageTables() {
		if err := t.readUpTo(ctx, table, cut); err != nil {
			return nil, err
		}
		if err := t.settleProcessing(ctx, table); err != nil {
			return nil, err
		}
	}
	progress.Cut = cut.Seq
	return progress, nil
}

// readUpTo reads table from the cursor up to cut. On a sparse cut it queues the part of the cut's last window
// it got through for the late sweep, whether or not the read finished.
func (t *UsageTotals) readUpTo(ctx context.Context, table string, cut *UsageCut) error {
	if cut.Sparse && cut.Seq[table] > 0 {
		defer func() { t.noteSparseCut(table, cut.Seq[table], t.after[table]) }()
	}
	for t.after[table] < cut.Seq[table] {
		queryStart := time.Now()
		rows, reached, err := t.reader.ReadUsageRows(ctx, table, t.after[table], cut.Seq[table], t.since)
		if err != nil {
			return err
		}
		if t.paced {
			paceWait(ctx, time.Since(queryStart))
		}
		t.add(table, rows)
		passed := reached - t.after[table]
		if cut.Sparse {
			passed = int64(len(rows))
			t.noteSeen(table, rows, seenFloor(cut.Seq[table]))
		}
		t.rows.Add(passed)
		t.after[table] = reached
		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}
	}
	return nil
}

// settleProcessing reads the rows of table that were processing when read, and adds the ones that are final now.
//
// A row the read does not return was deleted, such as by the log cleaner, or sits on a ClickHouse replica that
// has not received it yet. The two look the same, so the id stays pending, with the time it was first missing,
// until it has been missing for longer than ClickHouseLateWindow plus ClickHouseMaxClockSkew, the time the
// late sweep also allows a row to become readable. Then it counts nothing.
func (t *UsageTotals) settleProcessing(ctx context.Context, table string) error {
	pending := t.processing[table]
	if len(pending) == 0 {
		return nil
	}
	ids := make([]string, 0, len(pending))
	for id := range pending {
		ids = append(ids, id)
	}
	rows, err := t.reader.ReadUsageRowsByID(ctx, table, ids)
	if err != nil {
		return err
	}
	for _, row := range rows {
		delete(pending, row.ID)
	}
	now := time.Now()
	for id, missingSince := range pending {
		if missingSince.IsZero() {
			pending[id] = now
		} else if now.Sub(missingSince) > ClickHouseLateWindow+ClickHouseMaxClockSkew {
			delete(pending, id)
		}
	}
	if len(pending) == 0 {
		delete(t.processing, table)
	}
	t.add(table, rows)
	return nil
}

// add adds final rows to their counters and sets processing rows aside.
func (t *UsageTotals) add(table string, rows []UsageRow) {
	for _, row := range rows {
		if row.Processing {
			if t.processing[table] == nil {
				t.processing[table] = make(map[string]time.Time)
			}
			t.processing[table][row.ID] = time.Time{}
			continue
		}
		stamp := row.Timestamp.UnixNano()
		if row.Cost != 0 {
			t.addTo(UsageBudget, row.BudgetIDs, stamp, row.Cost)
		}
		if row.Tokens != 0 {
			t.addTo(UsageRateLimitTokens, row.RateLimitIDs, stamp, float64(row.Tokens))
		}
		if row.Requests != 0 {
			t.addTo(UsageRateLimitRequests, row.RateLimitIDs, stamp, float64(row.Requests))
		}
	}
}

// addTo adds value to each named counter of a kind whose window the row falls in.
func (t *UsageTotals) addTo(kind UsageKind, ids []string, stamp int64, value float64) {
	counters := t.totals[kind]
	for _, id := range ids {
		if total, ok := counters[id]; ok && stamp >= total.since {
			total.value += value
			counters[id] = total
		}
	}
}

// Lag is how many rows have been numbered since the last CatchUp, across the tables: how far the cursor is
// behind the head of the logs. Gaps in the numbering make it an upper bound. Sparse numbers say nothing about
// the rows between them, so Lag is 0 there: one CatchUp reads up to the head, and the catch-up inside each
// batch's freeze reads the rest.
func (t *UsageTotals) Lag(ctx context.Context) (int64, error) {
	head, err := t.reader.GetUsageCut(ctx)
	if err != nil {
		return 0, err
	}
	if head.Sparse {
		return 0, nil
	}
	var lag int64
	for _, table := range UsageTables() {
		lag += max(head.Seq[table]-t.after[table], 0)
	}
	return lag, nil
}

// ExpectedRows is how many rows the first CatchUp is about to pass on a store with sparse numbers, where Lag
// cannot tell: the rows of every table that name a counter, from the oldest window start. sparse says the
// store's numbers are sparse. On a store with dense numbers, and once a CatchUp has run, rows is 0: Lag tells
// there. The count is for showing progress, so rows logged after it are not in it.
func (t *UsageTotals) ExpectedRows(ctx context.Context) (rows int64, sparse bool, err error) {
	head, err := t.reader.GetUsageCut(ctx)
	if err != nil {
		return 0, false, err
	}
	if !head.Sparse || t.started {
		return 0, head.Sparse, nil
	}
	for _, table := range UsageTables() {
		count, err := t.reader.CountUsageRows(ctx, table, t.since)
		if err != nil {
			return 0, true, err
		}
		rows += count
	}
	return rows, true, nil
}

// Value returns what the logs say a counter is for its window, and whether the counter is followed.
func (t *UsageTotals) Value(kind UsageKind, id string) (value float64, since time.Time, ok bool) {
	total, ok := t.totals[kind][id]
	return total.value, windowStart(total.since), ok
}

// Retire stops following a counter, so rows read from now on do not count for it and its entry is freed.
// It remembers the counter's window start, so a row the late sweep finds can still be charged to it.
func (t *UsageTotals) Retire(kind UsageKind, id string) {
	if total, ok := t.totals[kind][id]; ok {
		t.retired[kind][id] = total.since
	}
	delete(t.totals[kind], id)
}

// Rows is how many log rows the cursor has passed in all, including those of a CatchUp still running. It
// counts every row of the ranges read, not only the ones that name a counter.
func (t *UsageTotals) Rows() int64 { return t.rows.Load() }
