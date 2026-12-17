package logstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// The usage sync follows the logs with a cursor. Rows are read by insert order, never by timestamp: a row's
// timestamp is when its request started, and the batched log writer can insert it later than rows with newer
// timestamps, so a timestamp cut can miss it. Every log table the sync reads has its own insert-order number,
// inc_number, so a cut holds one number per table.
//
// GetUsageCut takes a cut N per table, the newest insert-order number handed out so far, and WaitUsageCut
// waits until every writer that could still commit a number at or below a cut has finished. After that every
// row with a number at or below its table's cut is committed and visible, and no lower number can appear.
// ReadUsageRows then reads the rows above the previous cut up to the new one (see usagecursor.go).
//
// On ClickHouse inc_number is a snowflake id the server generates when it builds an insert block: the server's
// clock in milliseconds in the high bits, so it grows with time but is far from dense. The cut is a snowflake
// the server generates now. An insert that took a number at or below it was running when the cut was taken,
// so WaitUsageCut waits for the inserts running on that server then to finish. That is exact for one server.
// An insert on another replica, or a part a replica has not fetched yet, can still show up below a cut later;
// UsageTotals.SweepLate reads each cut's last ClickHouseLateWindow, widened by ClickHouseMaxClockSkew for
// servers whose clocks differ, again once that window has passed and
// returns the rows that appeared meanwhile (see usagelate.go).
//
// On PostgreSQL every range is a range scan of the btree on inc_number of its table (idx_logs_inc_number and
// its siblings, see usageIndexes). Without the index the same read is a scan of the whole table, so
// CheckUsageIndexes refuses the sync until the indexes are valid.

// ErrUsageCutUnsupported says the usage sync cannot read this log store: it reads PostgreSQL and ClickHouse.
// SQLite is refused, because it can hand a deleted row's number to a new row, and a row numbered below the
// cursor is never read.
var ErrUsageCutUnsupported = errors.New("syncing usage from logs needs PostgreSQL or ClickHouse as the log database. This gateway stores its logs in a database that is not supported, such as SQLite")

// AllowSQLiteUsageReads lets CheckUsageIndexes and GetUsageCut accept SQLite. Tests that run the sync over a SQLite log store
// set it; nothing else should.
var AllowSQLiteUsageReads = false

// UsageCut is an insert-order boundary of a split read, and the writers that had to finish before it was safe
// to read up to it.
//
// Seq holds the cut of each table: every row of the table numbered at or below it belongs to the reads up to
// this cut. Sparse says the numbers are not one per row (ClickHouse snowflakes), so the distance between two
// numbers says nothing about how many rows lie between them.
type UsageCut struct {
	Seq     map[string]int64 // per table name
	Sparse  bool             // numbers are snowflakes, not one per row
	writers []string
}

const processingStatus = "processing"

// ErrUsageIndexNotReady says an index the usage sync reads through is missing or still being built.
var ErrUsageIndexNotReady = errors.New("the log database is still building the indexes this sync reads through, which can take a while after an upgrade. Try again in a few minutes")

// usageIndexes is the btree on inc_number of each table the sync reads. They are built in the background after
// the migration that adds the columns (see performanceIndexes).
var usageIndexes = map[string]string{
	"logs":          "idx_logs_inc_number",
	"mcp_tool_logs": "idx_mcp_logs_inc_number",
	"relay_logs":    "idx_relay_logs_inc_number",
}

// ErrUsageSequenceCached says an inc_number sequence the sync reads has a cache above 1. With a cache, a
// session takes a block of numbers at once and hands them out later, so a number below the sequence's
// last_value can still appear in a row committed after the cut, and a range read would miss it.
var ErrUsageSequenceCached = errors.New("the log database hands out row numbers in blocks, so the sync could miss log entries. Ask your database admin to set CACHE 1 on the inc_number sequence of each log table, restart every gateway and any other writer of the log database, and try again")

// ErrUsageSequenceMissing says a PostgreSQL log table's inc_number column has no sequence it owns, which the
// cut reads to find where the logs end. Migrations add it when a gateway on this version starts, and a restart
// retries a step a busy table made give up. A sequence dropped after that has to be recreated, and one
// detached has to be owned again, and either has to continue above every number already handed out,
// rolled-back ones included, or new rows would reuse numbers a cursor has already read past. The repair in the
// message covers both: it creates the sequence only if it is gone and never moves it back.
var ErrUsageSequenceMissing = errors.New("a log table is missing the sequence that numbers its rows, so the sync cannot tell where the logs end. To fix it: (1) Restart one gateway. Its startup migrations add the sequence if they did not finish before, which a busy table can cause. If it is still missing, ask your database admin to do the rest. (2) Stop every gateway and any other process that writes to the log database, and run no usage sync until step 6. (3) Pick the sequence, with <schema> as the schema <table> is in. Read the column default with SELECT column_default FROM information_schema.columns WHERE table_schema = '<schema>' AND table_name = '<table>' AND column_name = 'inc_number'. If it names a sequence that still exists, is in <schema>, and no other column owns (SELECT refobjid::regclass FROM pg_depend WHERE objid = '<that sequence>'::regclass AND deptype = 'a' returns no row), use it, since it may have been renamed. A sequence another column owns belongs to that table, so leave it alone. Otherwise use <table>_inc_number_seq, or, if a sequence by that name exists and another column owns it, a name no relation in <schema> uses. <sequence> below is the one you picked. (4) Connect as the owner of <table> and run SET search_path TO <schema>, so the sequence is created in the table's schema with the table's owner, which OWNED BY requires. If <sequence> already exists under another role, have a superuser run ALTER SEQUENCE <sequence> OWNER TO <the table owner> first. (5) Run CREATE SEQUENCE IF NOT EXISTS <sequence>; ALTER SEQUENCE <sequence> CACHE 1 INCREMENT BY 1 NO CYCLE OWNED BY <table>.inc_number; SELECT setval('<sequence>', GREATEST(last_value, (SELECT COALESCE(max(inc_number), 0) FROM <table>), (extract(epoch FROM now()) * 1000000)::bigint)) FROM <sequence>; ALTER TABLE <table> ALTER COLUMN inc_number SET DEFAULT nextval('<sequence>'); This keeps a sequence that still exists but lost its owner, and creates one only if it is gone. (6) Start the gateways and run a new sync. The setval moves the sequence to the current time in microseconds, or to the table's highest number or where it already is if either is higher. That normally puts new numbers above any number handed out or any saved cursor reached, and the sync reads across the jump in one step. Only use it when you are sure it is above every number the sequence ever handed out and every number a saved usage sync cursor reached. If you are not sure of either, for example because a dropped sequence had been moved above the current time by hand or the database clock went back, set it above the highest value it was ever given instead, and if that value is unknown, discard the saved usage sync state and run a full sync from scratch")

// ErrUsageSequenceNotDefault says a PostgreSQL log table's inc_number owns its sequence, which the cut reads,
// but its default does not take numbers from it. The writers leave inc_number out, so new rows get no number,
// or one from another sequence, and the sync misses them. The owned sequence still holds the highest number it
// handed out, so the repair continues from it and leaves any other sequence the default names alone. It wraps
// ErrUsageSequenceMissing, so a caller that handles that one handles this one too.
var ErrUsageSequenceNotDefault error = &refinedError{parent: ErrUsageSequenceMissing, msg: "a log table's row numbers do not come from the sequence the sync reads, so the sync could miss log entries. Ask your database admin to fix the default, with <table> and <sequence> as this error names them: (1) Stop every gateway and any other process that writes to the log database, and run no usage sync until step 3. (2) Connected as the owner of <table>, run SELECT setval('<sequence>', GREATEST(last_value, (SELECT COALESCE(max(inc_number), 0) FROM <table>), (extract(epoch FROM now()) * 1000000)::bigint)) FROM <sequence>; ALTER TABLE <table> ALTER COLUMN inc_number SET DEFAULT nextval('<sequence>'); (3) Start the gateways and run a new sync. Leave any other sequence the old default named as it is: it may belong to another table"}

// ErrUsageSequenceNotAscending says an inc_number sequence cycles or counts down, so it can hand a new row a
// number below a cut the sync has read past, and the read would miss the row. Bifrost's migrations never create
// one; it takes a sequence made or altered by hand.
var ErrUsageSequenceNotAscending = errors.New("a log table's sequence can number new rows below rows already written, so the sync could miss log entries. Ask your database admin to run ALTER SEQUENCE <sequence> INCREMENT BY 1 NO CYCLE, with <sequence> as this error names it, and try again")

// refinedError is a sentinel with its own message that errors.Is also matches against a broader parent.
type refinedError struct {
	parent error
	msg    string
}

// Error returns the refined error's own message, not the parent's.
func (e *refinedError) Error() string { return e.msg }

// Unwrap returns the parent, so errors.Is matches it too.
func (e *refinedError) Unwrap() error { return e.parent }

// CheckUsageIndexes implements UsageCutReader. On PostgreSQL it looks every index of usageIndexes up in the
// catalog, in the current schema and on the table it belongs to, and fails unless each exists and is valid: a
// concurrent build that is running, or one that failed, leaves it missing or invalid. It also refuses a
// sequence that is missing (see ErrUsageSequenceMissing) or has a cache (see ErrUsageSequenceCached). On
// ClickHouse it waits for the minmax indexes on inc_number (see checkClickHouseUsageIndexes). Every other
// store, SQLite included, is refused with ErrUsageCutUnsupported, unless AllowSQLiteUsageReads lets a test
// through on SQLite.
func (s *RDBLogStore) CheckUsageIndexes(ctx context.Context) error {
	switch s.db.Dialector.Name() {
	case "postgres":
	case "clickhouse":
		return s.checkClickHouseUsageIndexes(ctx)
	case "sqlite":
		if AllowSQLiteUsageReads {
			return nil
		}
		return ErrUsageCutUnsupported
	default:
		return ErrUsageCutUnsupported
	}
	var notReady []string
	for _, source := range usageSources {
		name := usageIndexes[source.table]
		var ready bool
		err := s.db.WithContext(ctx).Raw(`SELECT COALESCE(bool_and(pi.indisvalid AND pi.indisready), false)
FROM pg_class pc
JOIN pg_index pi ON pi.indrelid = pc.oid
JOIN pg_class ic ON ic.oid = pi.indexrelid
WHERE pc.relnamespace = to_regnamespace(current_schema()) AND pc.relname = ? AND ic.relname = ?`, source.table, name).Row().Scan(&ready)
		if err != nil {
			return fmt.Errorf("could not check that the log database is ready (index %s). Try again: %w", name, err)
		}
		if !ready {
			notReady = append(notReady, name)
		}
	}
	if len(notReady) > 0 {
		return fmt.Errorf("%w (still building: %s)", ErrUsageIndexNotReady, strings.Join(notReady, ", "))
	}
	for _, source := range usageSources {
		if err := s.checkUsageSequenceCache(ctx, source.table); err != nil {
			return err
		}
	}
	return nil
}

// checkUsageSequenceCache returns ErrUsageSequenceMissing when table's inc_number has no sequence of its own,
// ErrUsageSequenceNotDefault when its default does not take numbers from that sequence, and
// ErrUsageSequenceCached when that sequence caches more than one number per session, and
// ErrUsageSequenceNotAscending when it cycles or does not count up. It runs once, from
// CheckUsageIndexes at the start of a sync, not on every cut.
func (s *RDBLogStore) checkUsageSequenceCache(ctx context.Context, table string) error {
	var sequence string
	if err := s.db.WithContext(ctx).Raw("SELECT COALESCE(pg_get_serial_sequence(?, 'inc_number'), '')", table).Scan(&sequence).Error; err != nil {
		return fmt.Errorf("could not check that the log database is ready (table %s). Try again: %w", table, err)
	}
	if sequence == "" {
		return fmt.Errorf("%w (table %s)", ErrUsageSequenceMissing, table)
	}
	// A nextval default records a dependency on its sequence, which ties the default to the owned sequence
	// whatever name either goes by.
	var fromSequence bool
	if err := s.db.WithContext(ctx).Raw(`SELECT EXISTS (SELECT 1 FROM pg_attrdef d
JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
JOIN pg_depend dep ON dep.classid = 'pg_attrdef'::regclass AND dep.objid = d.oid AND dep.refclassid = 'pg_class'::regclass AND dep.refobjid = to_regclass(?)
WHERE d.adrelid = to_regclass(?) AND a.attname = 'inc_number' AND pg_get_expr(d.adbin, d.adrelid) LIKE 'nextval(%')`, sequence, table).Scan(&fromSequence).Error; err != nil {
		return fmt.Errorf("could not check that the log database is ready (table %s). Try again: %w", table, err)
	}
	if !fromSequence {
		return fmt.Errorf("%w (table %s, sequence %s)", ErrUsageSequenceNotDefault, table, sequence)
	}
	var cache int64
	if err := s.db.WithContext(ctx).Raw("SELECT COALESCE(max(seqcache), 1) FROM pg_sequence WHERE seqrelid = to_regclass(?)", sequence).Scan(&cache).Error; err != nil {
		return fmt.Errorf("could not check that the log database is ready (table %s). Try again: %w", table, err)
	}
	if cache > 1 {
		return fmt.Errorf("%w (table %s has CACHE %d)", ErrUsageSequenceCached, table, cache)
	}
	var ascending bool
	if err := s.db.WithContext(ctx).Raw("SELECT COALESCE(bool_and(NOT seqcycle AND seqincrement > 0), true) FROM pg_sequence WHERE seqrelid = to_regclass(?)", sequence).Scan(&ascending).Error; err != nil {
		return fmt.Errorf("could not check that the log database is ready (table %s). Try again: %w", table, err)
	}
	if !ascending {
		return fmt.Errorf("%w (table %s, sequence %s)", ErrUsageSequenceNotAscending, table, sequence)
	}
	return nil
}

// GetUsageCut implements UsageCutReader. On PostgreSQL the cut of a table is the last value of the sequence
// behind its inc_number, and the writers are the transactions holding a row-exclusive lock on any of the
// tables: a writer takes that lock before it takes a number, so any transaction that took a number at or below
// a cut is listed. This assumes only Bifrost writes the log tables, and Bifrost never uses two-phase commit:
// a prepared transaction's locks have no backend (pg_locks.pid is NULL), so a row an outside client inserted
// and prepared would not hold the cut, and committing it after the read would leave it uncounted. On
// ClickHouse the cut is a snowflake generated now, and the writers are the inserts
// running on the server. On SQLite, which only tests reach through AllowSQLiteUsageReads, the row id is the
// insert-order number, and the single writer needs no waiting.
func (s *RDBLogStore) GetUsageCut(ctx context.Context) (*UsageCut, error) {
	cut := &UsageCut{Seq: make(map[string]int64, len(usageSources))}
	switch s.db.Dialector.Name() {
	case "postgres":
		for _, source := range usageSources {
			var sequence string
			if err := s.db.WithContext(ctx).Raw("SELECT COALESCE(pg_get_serial_sequence(?, 'inc_number'), '')", source.table).Scan(&sequence).Error; err != nil {
				return nil, err
			}
			if sequence == "" {
				return nil, fmt.Errorf("%w (table %s)", ErrUsageSequenceMissing, source.table)
			}
			var last struct {
				LastValue int64
				IsCalled  bool
			}
			// The sequence name comes from the catalog, already quoted where it needs to be.
			if err := s.db.WithContext(ctx).Raw("SELECT last_value, is_called FROM " + sequence).Scan(&last).Error; err != nil {
				return nil, err
			}
			if last.IsCalled {
				cut.Seq[source.table] = last.LastValue
			} else {
				cut.Seq[source.table] = 0
			}
		}
		if err := s.db.WithContext(ctx).Raw(`SELECT DISTINCT virtualtransaction FROM pg_locks
WHERE `+usageTablesLocked()+` AND mode = 'RowExclusiveLock' AND granted AND pid <> pg_backend_pid()`).Pluck("virtualtransaction", &cut.writers).Error; err != nil {
			return nil, err
		}
		return cut, nil
	case "clickhouse":
		// The snowflake comes first: an insert that took a number at or below it is already running when the
		// running inserts are listed next, or it has finished and its rows are committed.
		var seq int64
		if err := s.db.WithContext(ctx).Raw("SELECT toInt64(generateSnowflakeID())").Scan(&seq).Error; err != nil {
			return nil, err
		}
		for _, source := range usageSources {
			cut.Seq[source.table] = seq
		}
		cut.Sparse = true
		// Only inserts into a usage table of this database can add rows below the cut. An insert into another
		// table, however long it runs, is not waited for. system.processes names no target table, so the
		// query text is matched; a target without a database is in the database the insert ran in.
		pattern := clickHouseUsageInsert()
		if err := s.db.WithContext(ctx).Raw(`SELECT query_id FROM system.processes
WHERE query_kind = 'Insert' AND match(query, ?) AND if(extract(query, ?) = '', current_database, extract(query, ?)) = currentDatabase()`, pattern, pattern, pattern).Pluck("query_id", &cut.writers).Error; err != nil {
			return nil, err
		}
		return cut, nil
	case "sqlite":
		// Refused here too, not only in CheckUsageIndexes, so a caller that skips the check cannot read past a
		// number SQLite hands out again.
		if !AllowSQLiteUsageReads {
			return nil, ErrUsageCutUnsupported
		}
		for _, source := range usageSources {
			var seq int64
			if err := s.db.WithContext(ctx).Raw("SELECT COALESCE(MAX(rowid), 0) FROM " + source.table).Scan(&seq).Error; err != nil {
				return nil, err
			}
			cut.Seq[source.table] = seq
		}
		return cut, nil
	default:
		return nil, ErrUsageCutUnsupported
	}
}

// clickHouseUsageInsert is the RE2 pattern for the text of an insert into one of the usage tables. It allows
// leading comments, the optional TABLE keyword and quoted names, and needs the table name to end there, so
// logs matches and logs_archive does not. Only the keywords ignore case: ClickHouse table names are case
// sensitive, so Logs is another table. Its one group is the database the target names, empty when the
// target has none.
func clickHouseUsageInsert() string {
	tables := make([]string, len(usageSources))
	for i, source := range usageSources {
		tables[i] = source.table
	}
	return "(?s)^(?:\\s|/\\*.*?\\*/|--[^\\n]*\\n)*(?i:insert)\\s+(?i:into)\\s+(?:(?i:table)\\s+)?(?:[`\"]?([^`\".\\s]+)[`\"]?\\s*\\.\\s*)?[`\"]?(?:" + strings.Join(tables, "|") + ")[`\"]?(?:\\s|\\(|$)"
}

// usageTablesLocked is the pg_locks condition that picks the locks on the tables the sync reads. pg_locks
// covers every database of the server, and a relation OID is only unique within one, so the condition also
// names the current database.
func usageTablesLocked() string {
	relations := make([]string, len(usageSources))
	for i, source := range usageSources {
		relations[i] = "'" + source.table + "'::regclass"
	}
	return "database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND relation IN (" + strings.Join(relations, ", ") + ")"
}

// WaitUsageCut implements UsageCutReader.
func (s *RDBLogStore) WaitUsageCut(ctx context.Context, cut *UsageCut) error {
	if s.db.Dialector.Name() == "clickhouse" {
		return s.waitClickHouseCut(ctx, cut)
	}
	if s.db.Dialector.Name() != "postgres" || len(cut.writers) == 0 {
		return nil
	}
	for {
		var running int64
		// The array goes to the driver as one parameter; gorm would expand a slice behind a ? into a list.
		if err := s.db.Statement.ConnPool.QueryRowContext(ctx, `SELECT count(*) FROM pg_locks
WHERE `+usageTablesLocked()+` AND mode = 'RowExclusiveLock' AND granted AND virtualtransaction = ANY($1::text[])`, cut.writers).Scan(&running); err != nil {
			return err
		}
		if running == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// waitClickHouseCut waits until the inserts listed by GetUsageCut have left system.processes, which a
// synchronous insert does once its parts are committed.
func (s *RDBLogStore) waitClickHouseCut(ctx context.Context, cut *UsageCut) error {
	for len(cut.writers) > 0 {
		var running int64
		if err := s.db.WithContext(ctx).Raw("SELECT count() FROM system.processes WHERE query_id IN ?", cut.writers).Scan(&running).Error; err != nil {
			return err
		}
		if running == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

// clickHouseUsageIndexes is the minmax index on inc_number of each table the sync reads on ClickHouse.
var clickHouseUsageIndexes = map[string]string{
	"logs":          "idx_logs_inc_number",
	"mcp_tool_logs": "idx_mcp_logs_inc_number",
	"relay_logs":    "idx_relay_logs_inc_number",
}

// checkClickHouseUsageIndexes returns ErrUsageIndexNotReady while a minmax index on inc_number is missing or
// its MATERIALIZE INDEX backfill still runs: until then the parts written before the index are read whole.
func (s *RDBLogStore) checkClickHouseUsageIndexes(ctx context.Context) error {
	var notReady []string
	for _, source := range usageSources {
		name := clickHouseUsageIndexes[source.table]
		var present, pending int64
		if err := s.db.WithContext(ctx).Raw("SELECT count() FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = ? AND name = ?", source.table, name).Scan(&present).Error; err != nil {
			return fmt.Errorf("could not check that the log database is ready (index %s). Try again: %w", name, err)
		}
		if err := s.db.WithContext(ctx).Raw("SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = ? AND NOT is_done AND position(command, ?) > 0", source.table, name).Scan(&pending).Error; err != nil {
			return fmt.Errorf("could not check that the log database is ready (index %s). Try again: %w", name, err)
		}
		if present == 0 || pending > 0 {
			notReady = append(notReady, name)
		}
	}
	if len(notReady) > 0 {
		return fmt.Errorf("%w (still building: %s)", ErrUsageIndexNotReady, strings.Join(notReady, ", "))
	}
	return nil
}
