package logstore

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/bytedance/sonic"
)

// UsageRow is what one log row adds to the counters it names, with the table's usage rules already applied
// (see usageSources and usageSourceRow): cost goes to the budgets, tokens to the token windows of the rate
// limits, requests to their request windows. A row still processing carries nothing yet; it is read again by
// id, and by then its usage is final.
type UsageRow struct {
	Table        string
	ID           string
	Timestamp    time.Time
	Processing   bool
	Cost         float64
	Tokens       int64
	Requests     int64
	BudgetIDs    []string
	RateLimitIDs []string
	// Number is the row's insert-order number where the read selects it (ClickHouse), else 0.
	Number int64
}

// UsageCutReader is implemented by stores that can follow the usage logs by insert order. The cursor's
// owner holds a cut per table: it reads the rows above the previous cut up to a new one, in chunks, and
// reads the rows still processing again by id.
type UsageCutReader interface {
	// CheckUsageIndexes returns ErrUsageIndexNotReady when a range read would scan a whole table, because an
	// index on inc_number is missing or still being built. The sync does not start until it returns nil.
	CheckUsageIndexes(ctx context.Context) error
	// GetUsageCut takes a cut and notes the writers to wait for.
	GetUsageCut(ctx context.Context) (*UsageCut, error)
	// WaitUsageCut returns once every writer noted by GetUsageCut has finished, or ctx ends.
	WaitUsageCut(ctx context.Context, cut *UsageCut) error
	// ReadUsageRows reads the rows of table numbered above after, up to a chunk of at most UsageChunkSpan
	// numbers and never past upTo, that carry budget or rate limit ids and are not older than since (the
	// zero time reads all). It returns the number the read reached: the caller continues from there until it
	// equals upTo. A chunk with no rows may reach past its span, to just below the next number in use, so a
	// gap in the numbers costs one read. Only the columns the usage rules need are read.
	ReadUsageRows(ctx context.Context, table string, after, upTo int64, since time.Time) (rows []UsageRow, reached int64, err error)
	// ReadUnnumberedUsageRows reads the rows with no insert-order number, which a migration left on the rows
	// written before the column existed. They are older than any cut, so they are read once, at the start, by
	// timestamp range and never by a scan for the missing number.
	ReadUnnumberedUsageRows(ctx context.Context, table string, since time.Time) ([]UsageRow, error)
	// ReadUsageRowsByID reads the rows with the given ids, which were processing when they were first read.
	ReadUsageRowsByID(ctx context.Context, table string, ids []string) ([]UsageRow, error)
	// CountUsageRows counts the rows of table that carry budget or rate limit ids and are not older than
	// since (the zero time counts all). It is a total to show progress against, taken once before a read
	// starts, so rows logged after it are not in it.
	CountUsageRows(ctx context.Context, table string, since time.Time) (int64, error)
}

// UsageChunkSpan is how many insert-order numbers one ReadUsageRows covers. Gaps in the numbering make a
// chunk smaller, never larger, so it bounds the rows one read holds in memory. It is a variable so a test
// can force several chunks from few rows.
var UsageChunkSpan int64 = 20000

// usageByIDChunk bounds the ids of one lookup of rows by id.
const usageByIDChunk = 500

// UsageTables lists the log tables the usage rules read.
func UsageTables() []string {
	tables := make([]string, len(usageSources))
	for i, source := range usageSources {
		tables[i] = source.table
	}
	return tables
}

// usageSourceOf returns the usage rules of a table.
func usageSourceOf(table string) (usageSource, error) {
	for _, source := range usageSources {
		if source.table == table {
			return source, nil
		}
	}
	return usageSource{}, fmt.Errorf("%s is not a table the usage sync reads", table)
}

// usageRecord is one row as the database returns it for the usage rules.
type usageRecord struct {
	ID           string
	Timestamp    time.Time
	Status       string
	Cost         float64
	TotalTokens  int64
	BudgetIDs    string
	RateLimitIDs string
	IsRequest    int
	SkipRequests int
	SkipTokens   int
	// IncNumber is selected only by the ClickHouse read, which continues from the last row of a full chunk.
	IncNumber int64
}

// usageSelect is the select list for a source: the columns of usageRecord and nothing else, so a chunk never
// pulls the request and response bodies. The marker checks run in the database for the same reason.
func (s *RDBLogStore) usageSelect(source usageSource) string {
	clickhouse := s.db.Dialector.Name() == "clickhouse"
	tokens := "0"
	if source.hasTokens {
		tokens = "COALESCE(total_tokens, 0)"
	}
	skipRequests, skipTokens := "0", "0"
	if source.markers {
		skipRequests = metadataMarkerSet(clickhouse, MetadataSkipRequests)
		skipTokens = metadataMarkerSet(clickhouse, MetadataSkipTokens)
	}
	return fmt.Sprintf("id, timestamp, status, COALESCE(cost, 0) AS cost, %s AS total_tokens, COALESCE(budget_ids, '') AS budget_ids, COALESCE(rate_limit_ids, '') AS rate_limit_ids, CASE WHEN %s = '%s' THEN 1 ELSE 0 END AS is_request, %s AS skip_requests, %s AS skip_tokens",
		tokens, source.requestColumn, source.requestValue, skipRequests, skipTokens)
}

// metadataMarkerSet is the SQL that is 1 when a row's metadata sets the marker key to JSON true, and 0
// otherwise. ClickHouse reads it with JSONExtractBool, which returns 0 for text that is not JSON. The metadata
// column is text on PostgreSQL and SQLite, and a cast to JSON fails the whole read on a row that holds
// something else, so there the text is matched, with and without a space after the colon. A caller's string
// cannot match: its quotes are escaped, and the writer drops a caller's key with a marker's name.
func metadataMarkerSet(clickhouse bool, key string) string {
	if clickhouse {
		return "JSONExtractBool(COALESCE(metadata, ''), '" + key + "')"
	}
	return "CASE WHEN COALESCE(metadata, '') LIKE '%\"" + key + "\":true%' OR COALESCE(metadata, '') LIKE '%\"" + key + "\": true%' THEN 1 ELSE 0 END"
}

// usageAttributed is the row condition for rows that name at least one counter.
const usageAttributed = "(COALESCE(budget_ids, '') NOT IN ('', '[]') OR COALESCE(rate_limit_ids, '') NOT IN ('', '[]'))"

// ReadUsageRows implements UsageCutReader.
func (s *RDBLogStore) ReadUsageRows(ctx context.Context, table string, after, upTo int64, since time.Time) ([]UsageRow, int64, error) {
	source, err := usageSourceOf(table)
	if err != nil {
		return nil, 0, err
	}
	if s.db.Dialector.Name() == "clickhouse" {
		return s.readClickHouseUsageRows(ctx, source, after, upTo, since)
	}
	reached := min(after+UsageChunkSpan, upTo)
	if reached <= after {
		return nil, upTo, nil
	}
	column, err := s.insertOrderColumn()
	if err != nil {
		return nil, 0, err
	}
	query := fmt.Sprintf("SELECT %s FROM %s WHERE %s > ? AND %s <= ? AND %s", s.usageSelect(source), table, column, column, usageAttributed)
	args := []any{after, reached}
	query, args = s.sinceCondition(query, args, since)
	rows, err := s.scanUsageRows(ctx, source, query+" ORDER BY "+column, args)
	if err != nil || len(rows) > 0 || reached >= upTo {
		return rows, reached, err
	}
	// An empty chunk may open a gap in the numbers, such as a sequence moved forward by hand or a restore
	// leaves, or a run of rows the read skips, such as the ones older than since on a first catch-up. One
	// query finds the next row the read would return, under the same conditions, so either costs one query,
	// not one per UsageChunkSpan numbers.
	probe := fmt.Sprintf("SELECT min(%s) FROM %s WHERE %s > ? AND %s <= ? AND %s", column, table, column, column, usageAttributed)
	probeArgs := []any{reached, upTo}
	probe, probeArgs = s.sinceCondition(probe, probeArgs, since)
	var next sql.NullInt64
	if err := s.db.WithContext(ctx).Raw(probe, probeArgs...).Row().Scan(&next); err != nil {
		return nil, 0, fmt.Errorf("failed to find the next %s row: %w", table, err)
	}
	if !next.Valid {
		return nil, upTo, nil
	}
	return nil, next.Int64 - 1, nil
}

// ReadUnnumberedUsageRows implements UsageCutReader. SQLite numbers every row by its rowid, so it has none.
//
// On PostgreSQL the rows with no number are the ones written before the column existed. Nothing new is
// inserted among them, so they are read by timestamp, from since up to the moment the numbered rows begin,
// and never by scanning for the missing number: the timestamp index bounds the read, however many rows the
// table holds. The first numbered row is the lowest number, found through the inc_number index. Its insertion
// time bounds every unnumbered row, because a row's timestamp is when its request started and is never
// later than when the row was inserted. The inc_number condition stays as a filter, so a numbered row in
// the range is skipped. A table with no numbered row at all is unnumbered whole and is read from since.
//
// Known gap: an update re-inserts a ClickHouse row, and the insert writes inc_number only when it is set (the
// column is `default:(-);<-:create`), so updating a row from before the column existed gives it a new number.
// A sync whose windows reach back to that row and that already read it here then counts it again at that
// number.
func (s *RDBLogStore) ReadUnnumberedUsageRows(ctx context.Context, table string, since time.Time) ([]UsageRow, error) {
	source, err := usageSourceOf(table)
	if err != nil {
		return nil, err
	}
	switch s.db.Dialector.Name() {
	case "clickhouse":
		// The rows written before inc_number was added read as NULL (see clickhouseAddIncNumber). The scan is
		// bounded by the timestamp sort key, from since. A bare IS NULL is not used: ClickHouse rewrites it to
		// the column's null map, which a part written before the column existed fills as not null, so those
		// rows would match neither IS NULL nor a number range. ifNull evaluates the column itself.
		query := fmt.Sprintf("SELECT %s FROM %s WHERE ifNull(inc_number, -1) = -1 AND %s", s.usageSelect(source), table, usageAttributed)
		query, args := s.sinceCondition(query, nil, since)
		return s.scanUsageRows(ctx, source, query, args)
	case "postgres":
	default:
		return nil, nil
	}
	var firstNumbered []struct{ InsertedAt time.Time }
	if err := s.db.WithContext(ctx).Raw(fmt.Sprintf("SELECT COALESCE(created_at, timestamp) AS inserted_at FROM %s WHERE inc_number IS NOT NULL ORDER BY inc_number LIMIT 1", table)).Scan(&firstNumbered).Error; err != nil {
		return nil, fmt.Errorf("failed to find where the numbered %s rows begin: %w", table, err)
	}
	// COALESCE keeps the condition off the inc_number index, which would read every unnumbered row to
	// apply the timestamp bound, and on the timestamp index, which reads only the range.
	query := fmt.Sprintf("SELECT %s FROM %s WHERE COALESCE(inc_number, -1) = -1 AND %s", s.usageSelect(source), table, usageAttributed)
	var args []any
	if len(firstNumbered) > 0 {
		if !since.IsZero() && firstNumbered[0].InsertedAt.Before(since) {
			return nil, nil
		}
		query += " AND timestamp <= ?"
		args = append(args, firstNumbered[0].InsertedAt)
	}
	query, args = s.sinceCondition(query, args, since)
	return s.scanUsageRows(ctx, source, query, args)
}

// ReadUsageRowsByID implements UsageCutReader.
func (s *RDBLogStore) ReadUsageRowsByID(ctx context.Context, table string, ids []string) ([]UsageRow, error) {
	source, err := usageSourceOf(table)
	if err != nil {
		return nil, err
	}
	var out []UsageRow
	for start := 0; start < len(ids); start += usageByIDChunk {
		chunk := ids[start:min(start+usageByIDChunk, len(ids))]
		rows, err := s.scanUsageRows(ctx, source, fmt.Sprintf("SELECT %s FROM %s WHERE id IN ?", s.usageSelect(source), table), []any{chunk})
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

// CountUsageRows implements UsageCutReader. The count is bounded by the timestamp, which is the sort key on
// ClickHouse and indexed on PostgreSQL, so it reads only the range the usage read itself covers.
func (s *RDBLogStore) CountUsageRows(ctx context.Context, table string, since time.Time) (int64, error) {
	source, err := usageSourceOf(table)
	if err != nil {
		return 0, err
	}
	query, args := s.sinceCondition(fmt.Sprintf("SELECT count(*) FROM %s WHERE %s", source.table, usageAttributed), nil, since)
	var count int64
	if err := s.db.WithContext(ctx).Raw(query, args...).Scan(&count).Error; err != nil {
		return 0, fmt.Errorf("failed to count %s usage rows: %w", source.table, err)
	}
	return count, nil
}

// clickHouseSkew bounds how far the clocks of the gateways that stamp timestamp and the ClickHouse server
// that stamps inc_number may differ.
const clickHouseSkew = time.Minute

// ClickHouseChunkWindow is how much insert time one ClickHouse usage query covers first, as a span of
// snowflake numbers. inc_number is not in the sort key, so a query is bounded by a number span, which the
// minmax index on inc_number turns into the few granules written in that span. Without the bound every chunk
// would scan the whole table. A read that finds few rows doubles the span for its next query, up to
// clickHouseMaxChunkWindow, so quiet hours cost a few queries rather than one per minute.
var ClickHouseChunkWindow = time.Minute

// clickHouseMaxChunkWindow caps the span one query covers.
const clickHouseMaxChunkWindow = 6 * time.Hour

// readClickHouseUsageRows is ReadUsageRows on ClickHouse. Snowflake numbers are not dense, so a read covers at
// most ClickHouseChunkWindow of insert time, and at most UsageChunkSpan rows of it in number order, continuing
// from the last row of a full chunk. It starts no lower than the number of since, less clickHouseSkew: a row
// is inserted after its timestamp, so a row of the window has a higher number. The timestamp bounds, the sort
// key, prune the partitions and granules outside the read.
func (s *RDBLogStore) readClickHouseUsageRows(ctx context.Context, source usageSource, after, upTo int64, since time.Time) ([]UsageRow, int64, error) {
	var clock struct {
		Snowflake int64
		Millis    int64
	}
	if err := s.db.WithContext(ctx).Raw("SELECT toInt64(generateSnowflakeID()) AS snowflake, toUnixTimestamp64Milli(now64(3)) AS millis").Scan(&clock).Error; err != nil {
		return nil, 0, fmt.Errorf("failed to read the ClickHouse clock: %w", err)
	}
	// offset turns unix milliseconds into snowflake milliseconds, whatever epoch the server's version uses.
	offset := clock.Snowflake>>22 - clock.Millis
	if !since.IsZero() {
		after = max(after, (since.Add(-clickHouseSkew).UnixMilli()+offset)<<22)
	} else if after == 0 {
		// No window start: begin below the lowest number, not at the snowflake epoch. A table with no
		// numbered row has nothing to read up to the cut, so the read ends there instead of walking every
		// window from the epoch.
		var lowest int64
		if err := s.db.WithContext(ctx).Raw(fmt.Sprintf("SELECT ifNull(min(inc_number), 0) FROM %s", source.table)).Scan(&lowest).Error; err != nil {
			return nil, 0, fmt.Errorf("failed to find the first %s row: %w", source.table, err)
		}
		if lowest == 0 {
			return nil, upTo, nil
		}
		after = lowest - 1
	}
	if upTo <= after {
		return nil, upTo, nil
	}
	var rows []UsageRow
	window := ClickHouseChunkWindow
	for {
		end := min(upTo, after+window.Milliseconds()<<22)
		limit := UsageChunkSpan - int64(len(rows))
		query := fmt.Sprintf("SELECT %s, inc_number FROM %s WHERE inc_number > ? AND inc_number <= ? AND %s AND timestamp <= fromUnixTimestamp64Milli(?)",
			s.usageSelect(source), source.table, usageAttributed)
		args := []any{after, end, end>>22 - offset + clickHouseSkew.Milliseconds()}
		query, args = s.sinceCondition(query, args, since)
		// The store's connection reads with FINAL, which ignores skip indexes unless told otherwise. Using
		// the index is safe here: a re-insert keeps inc_number, so every version of a row lies in the same
		// number range and FINAL still sees them all.
		query += fmt.Sprintf(" ORDER BY inc_number LIMIT %d SETTINGS use_skip_indexes_if_final = 1", limit)
		var records []usageRecord
		if err := s.db.WithContext(ctx).Raw(query, args...).Scan(&records).Error; err != nil {
			return nil, 0, fmt.Errorf("failed to read %s usage rows: %w", source.table, err)
		}
		if int64(len(records)) == limit {
			// Two replicas can give rows the same number, and the next read starts above the number this one
			// reached. So a full chunk leaves out the rows of its last number and reaches just below it, and
			// the next read takes them together. A chunk that would be left empty keeps them.
			last := records[len(records)-1].IncNumber
			reached := last
			if records[0].IncNumber != last || len(rows) > 0 {
				for records[len(records)-1].IncNumber == last {
					records = records[:len(records)-1]
					if len(records) == 0 {
						break
					}
				}
				reached = last - 1
			}
			for _, record := range records {
				rows = append(rows, usageSourceRow(source, record))
			}
			return rows, reached, nil
		}
		for _, record := range records {
			rows = append(rows, usageSourceRow(source, record))
		}
		// The span is read whole. Stop at the cut, or once the chunk holds a fair share of rows; otherwise
		// read on with a wider span.
		if end == upTo || (len(rows) > 0 && int64(len(rows)) >= UsageChunkSpan/4) {
			return rows, end, nil
		}
		after = end
		window = min(2*window, clickHouseMaxChunkWindow)
	}
}

// insertOrderColumn is the column that numbers rows in insert order: inc_number on PostgreSQL, the rowid on SQLite.
func (s *RDBLogStore) insertOrderColumn() (string, error) {
	switch s.db.Dialector.Name() {
	case "postgres":
		return "inc_number", nil
	case "sqlite":
		return "rowid", nil
	}
	return "", ErrUsageCutUnsupported
}

// sinceCondition adds the timestamp bound on PostgreSQL and ClickHouse, where it spares the rows of windows that began later.
// SQLite keeps timestamps as text in whatever offset the writer had, so the caller's per-counter check alone is exact there.
func (s *RDBLogStore) sinceCondition(query string, args []any, since time.Time) (string, []any) {
	if since.IsZero() {
		return query, args
	}
	switch s.db.Dialector.Name() {
	case "postgres":
		return query + " AND timestamp >= ?", append(args, since)
	case "clickhouse":
		// The ClickHouse driver binds a time.Time as whole seconds, so the bound goes as epoch milliseconds.
		return query + " AND timestamp >= fromUnixTimestamp64Milli(?)", append(args, since.UnixMilli())
	}
	return query, args
}

// scanUsageRows runs a usage query and applies the table's usage rules to each row.
func (s *RDBLogStore) scanUsageRows(ctx context.Context, source usageSource, query string, args []any) ([]UsageRow, error) {
	var records []usageRecord
	if err := s.db.WithContext(ctx).Raw(query, args...).Scan(&records).Error; err != nil {
		return nil, fmt.Errorf("failed to read %s usage rows: %w", source.table, err)
	}
	rows := make([]UsageRow, len(records))
	for i, record := range records {
		rows[i] = usageSourceRow(source, record)
	}
	return rows, nil
}

// usageSourceRow applies the usage rules of a source to one row. They follow what governance charges
// (tracker.go UpdateUsage, fed by the post hooks of plugins/governance), per source:
//   - logs: cost and tokens are charged for a request that succeeded and for a failed or cancelled one the
//     provider still billed, and the logging plugin writes that billed cost and those tokens on the row, so
//     every row counts, whatever its status. A request counts for success only. A row marked
//     MetadataSkipRequests (an interaction settlement) counts no request, and a row marked MetadataSkipTokens
//     (a read of a stored run) counts no tokens.
//   - mcp_tool_logs: a tool call is counted and costed on success only. A failed call is charged nothing,
//     and its row carries no cost.
//   - relay_logs: every reply counts one request, success or not, and carries its cost. Governance records
//     the ids only for a reply, so a row with ids is a counted reply. A job settlement row adds cost and no
//     request. No tokens.
//
// Known gaps, where a row cannot say what governance did: a fallback chain charges each attempt but logs
// one row, and a live session counts its first unit only and logs one row. Rows written before the markers
// existed carry none, so a sync whose windows reach back before the upgrade counts each job settlement from
// then as a request, and each stored-run read from then for its tokens. A change to what governance
// charges needs the same change here.
func usageSourceRow(source usageSource, record usageRecord) UsageRow {
	row := UsageRow{
		Table:        source.table,
		ID:           record.ID,
		Timestamp:    record.Timestamp,
		Processing:   record.Status == processingStatus,
		Number:       record.IncNumber,
		BudgetIDs:    distinctIDs(record.BudgetIDs),
		RateLimitIDs: distinctIDs(record.RateLimitIDs),
	}
	if row.Processing {
		return row
	}
	row.Cost = record.Cost
	if source.hasTokens && record.SkipTokens == 0 {
		row.Tokens = record.TotalTokens
	}
	if record.IsRequest == 1 && record.SkipRequests == 0 {
		row.Requests = 1
	}
	return row
}

// distinctIDs parses a JSON list of ids and drops repeats, so a row naming one counter twice counts once.
func distinctIDs(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "[]" {
		return nil
	}
	var ids []string
	if err := sonic.UnmarshalString(raw, &ids); err != nil {
		return nil
	}
	seen := make(map[string]struct{}, len(ids))
	out := ids[:0]
	for _, id := range ids {
		if _, dup := seen[id]; dup || id == "" {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}
