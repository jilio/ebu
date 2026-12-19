package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	eventbus "github.com/jilio/ebu"
)

// trimSizes are the Data lengths of the events appendSizedTrimEvents writes.
var trimSizes = []int{5, 1, 3, 4, 2}

// appendSizedTrimEvents appends one event per size, one minute apart, whose
// Data is that many bytes long. Every third event (from the first) has
// tenant "a", the others tenant "b".
func appendSizedTrimEvents(t *testing.T, store *SQLiteStore, sizes []int) []eventbus.Offset {
	t.Helper()
	offsets := make([]eventbus.Offset, len(sizes))
	for i, size := range sizes {
		tenant := "b"
		if i%3 == 0 {
			tenant = "a"
		}
		offset, err := store.Append(t.Context(), &eventbus.Event{
			ID: fmt.Sprintf("e%d", i+1), Type: "t", Data: []byte(strings.Repeat("1", size)),
			Timestamp: trimEpoch.Add(time.Duration(i) * time.Minute), Metadata: map[string]string{"tenant": tenant},
		})
		if err != nil {
			t.Fatal(err)
		}
		offsets[i] = offset
	}
	return offsets
}

// checkSizeTotal fails unless the recorded payload total matches the events
// table.
func checkSizeTotal(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var recorded, actual int64
	if err := db.QueryRow(selectDataBytes).Scan(&recorded); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COALESCE(SUM(octet_length(data)), 0) FROM events`).Scan(&actual); err != nil {
		t.Fatal(err)
	}
	if recorded != actual {
		t.Fatalf("recorded size total %d, events hold %d bytes", recorded, actual)
	}
	return recorded
}

func TestTrimMaxBytes(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name    string
		policy  eventbus.RetentionPolicy
		through int // 1-based ID of the newest removed event; 0 = none
	}{
		{"exactly the log size", eventbus.RetentionPolicy{MaxBytes: 15}, 0},
		{"above the log size", eventbus.RetentionPolicy{MaxBytes: 1 << 62}, 0},
		{"one byte short", eventbus.RetentionPolicy{MaxBytes: 14}, 1},
		{"exactly the newest two", eventbus.RetentionPolicy{MaxBytes: 6}, 3},
		{"exactly the newest three", eventbus.RetentionPolicy{MaxBytes: 9}, 2},
		// e4+e5 = 6 bytes; e3 (3) does not fit in 8, and the smaller, older
		// e2 (1) is not kept to fill the room: the rule removes a prefix.
		{"stops at the first event over the limit", eventbus.RetentionPolicy{MaxBytes: 8}, 3},
		{"newest event larger than the limit", eventbus.RetentionPolicy{MaxBytes: 1}, 5},
		{"max events is stricter", eventbus.RetentionPolicy{MaxBytes: 14, MaxEvents: 2}, 3},
		{"max bytes is stricter than max events", eventbus.RetentionPolicy{MaxBytes: 6, MaxEvents: 4}, 3},
		{"older than is stricter", eventbus.RetentionPolicy{MaxBytes: 14, OlderThan: trimEpoch.Add(90 * time.Second)}, 2},
		{"max bytes is stricter than older than", eventbus.RetentionPolicy{MaxBytes: 2, OlderThan: trimEpoch.Add(90 * time.Second)}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newTrimStore(t)
			offsets := appendSizedTrimEvents(t, store, trimSizes)
			result, err := store.Trim(ctx, tc.policy)
			if err != nil {
				t.Fatal(err)
			}
			want := eventbus.OffsetOldest
			if tc.through > 0 {
				want = offsets[tc.through-1]
			}
			if result.Deleted != int64(tc.through) || result.TrimmedThrough != want {
				t.Fatalf("Trim = %+v, want deleted %d through %q", result, tc.through, want)
			}
			var ids []string
			for i := tc.through + 1; i <= len(offsets); i++ {
				ids = append(ids, fmt.Sprintf("e%d", i))
			}
			if got := trimmedIDs(t, store); got != strings.Join(ids, ",") {
				t.Fatalf("retained %q, want %q", got, strings.Join(ids, ","))
			}
			checkSizeTotal(t, store.db)
			// The boundary is durable: a zero policy reports it.
			if query, err := store.Trim(ctx, eventbus.RetentionPolicy{}); err != nil || query.TrimmedThrough != want {
				t.Fatalf("boundary query = %+v, %v", query, err)
			}
			if tc.through == 0 {
				return
			}
			// A prefix rule: a reader behind it is told where to resume.
			if tc.through > 1 {
				var trimmed *eventbus.OffsetTrimmedError
				if _, _, err := store.Read(ctx, offsets[0], 0); !errors.As(err, &trimmed) || trimmed.ResumeFrom != want {
					t.Fatalf("Read behind the boundary = %v", err)
				}
			}
			events, _, err := store.Read(ctx, want, 0)
			if err != nil || len(events) != len(ids) {
				t.Fatalf("Read from the boundary = %d events, %v", len(events), err)
			}
			for i, event := range events {
				if event.ID != ids[i] || len(event.Data) != trimSizes[tc.through+i] {
					t.Fatalf("event %d = %s with %d bytes", i, event.ID, len(event.Data))
				}
			}
		})
	}
}

func TestTrimMaxBytesEmptyLog(t *testing.T) {
	store := newTrimStore(t)
	result, err := store.Trim(t.Context(), eventbus.RetentionPolicy{MaxBytes: 1})
	if err != nil || result.Deleted != 0 || result.TrimmedThrough != eventbus.OffsetOldest {
		t.Fatalf("Trim on an empty log = %+v, %v", result, err)
	}
	if total := checkSizeTotal(t, store.db); total != 0 {
		t.Fatalf("size total = %d", total)
	}
	// Removing every event leaves a boundary and a zero total; appends
	// continue after it.
	offsets := appendSizedTrimEvents(t, store, []int{2, 2})
	if result, err := store.Trim(t.Context(), eventbus.RetentionPolicy{MaxBytes: 1}); err != nil || result.Deleted != 2 || result.TrimmedThrough != offsets[1] {
		t.Fatalf("Trim everything = %+v, %v", result, err)
	}
	if total := checkSizeTotal(t, store.db); total != 0 {
		t.Fatalf("size total = %d", total)
	}
	if _, tail, err := store.Read(t.Context(), eventbus.OffsetNewest, 0); err != nil || tail != offsets[1] {
		t.Fatalf("Read(OffsetNewest) = %q, %v", tail, err)
	}
	if offset, err := store.Append(t.Context(), &eventbus.Event{Type: "t", Data: []byte(`1`), Timestamp: trimEpoch}); err != nil || offset != formatOffset(3) {
		t.Fatalf("Append after Trim = %q, %v", offset, err)
	}
	checkSizeTotal(t, store.db)
}

// The size total follows every way events leave or change: other prefix
// rules, the partition cap, TruncateBefore, and writers that bypass the
// store (such as an earlier release appending to the same file).
func TestTrimMaxBytesTracksEveryRemoval(t *testing.T) {
	ctx := t.Context()
	store := newTrimStore(t)
	offsets := appendSizedTrimEvents(t, store, trimSizes)
	if _, err := store.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 100}); err != nil {
		t.Fatal(err)
	}
	if total := checkSizeTotal(t, store.db); total != 15 {
		t.Fatalf("installed size total = %d", total)
	}
	// The cap keeps e4 (tenant a) and e5 (tenant b): 6 bytes remain, so a
	// 6-byte limit removes nothing more.
	if result, err := store.Trim(ctx, eventbus.RetentionPolicy{PartitionKey: "tenant", MaxPerPartition: 1}); err != nil || result.Deleted != 3 {
		t.Fatalf("partition Trim = %+v, %v", result, err)
	}
	if result, err := store.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 6}); err != nil || result.Deleted != 0 || result.TrimmedThrough != eventbus.OffsetOldest {
		t.Fatalf("Trim within the limit after compaction = %+v, %v", result, err)
	}
	// Compaction holes are not counted: 5 bytes keep only e5, and the
	// boundary is e4 although e1-e3 were removed by the cap.
	if result, err := store.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 5}); err != nil || result.Deleted != 1 || result.TrimmedThrough != offsets[3] {
		t.Fatalf("Trim after compaction = %+v, %v", result, err)
	}
	checkSizeTotal(t, store.db)

	more := appendSizedTrimEvents(t, store, []int{7, 0, 9})
	if _, err := store.TruncateBefore(ctx, more[0]); err != nil {
		t.Fatal(err)
	}
	checkSizeTotal(t, store.db)
	// Raw writes: a TEXT payload counts its bytes, not its characters, and
	// rewriting a payload in place adjusts the total.
	for _, statement := range []string{
		`INSERT INTO events (type, data, timestamp) VALUES ('t', 'ü€', '2026-01-01T00:00:00Z')`,
		`INSERT INTO events (type, data, timestamp) VALUES ('t', x'00010203', '2026-01-01T00:00:00Z')`,
		`UPDATE events SET data = x'0001' WHERE data = x'00010203'`,
	} {
		if _, err := store.db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	if total := checkSizeTotal(t, store.db); total != 9+5+2 {
		t.Fatalf("size total = %d", total)
	}
	// 7 bytes keep the 5-byte TEXT row and the 2-byte BLOB row.
	if result, err := store.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 7}); err != nil || result.Deleted != 2 || result.TrimmedThrough != more[2] {
		t.Fatalf("Trim = %+v, %v", result, err)
	}
	checkSizeTotal(t, store.db)
}

// A database written before MaxBytes existed (or never trimmed by size)
// carries no size table: the first MaxBytes Trim sums the existing payloads
// once, without a schema migration, and earlier releases keep appending to
// the file through the triggers.
func TestTrimMaxBytesOnAnExistingDatabase(t *testing.T) {
	ctx := t.Context()
	path, offsets := readOnlyFixture(t) // five 1-byte payloads, no size table
	writer, err := New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	// An earlier retention run left its boundary behind.
	if _, err := writer.Trim(ctx, eventbus.RetentionPolicy{Through: offsets[0]}); err != nil {
		t.Fatal(err)
	}
	var tables int
	if err := writer.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE name LIKE 'ebu_data_bytes%'`).Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("size objects before MaxBytes = %d, %v", tables, err)
	}
	result, err := writer.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 2})
	if err != nil || result.Deleted != 2 || result.TrimmedThrough != offsets[2] {
		t.Fatalf("first MaxBytes Trim = %+v, %v", result, err)
	}
	if err := writer.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE name LIKE 'ebu_data_bytes%'`).Scan(&tables); err != nil || tables != 4 {
		t.Fatalf("size objects after MaxBytes = %d, %v (want the table and three triggers)", tables, err)
	}
	var version int
	if err := writer.db.QueryRow("SELECT MAX(version) FROM schema_version").Scan(&version); err != nil || version != currentSchemaVersion {
		t.Fatalf("schema version after MaxBytes = %d, %v", version, err)
	}
	checkSizeTotal(t, writer.db)

	// Another process that knows nothing about the size table (a plain
	// connection standing in for an earlier release) appends and deletes.
	other, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	for _, statement := range []string{
		`INSERT INTO events (type, data, timestamp) VALUES ('t', x'0102030405', '2026-01-01T00:00:00Z')`,
		`DELETE FROM events WHERE position = 4`,
	} {
		if _, err := other.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	if total := checkSizeTotal(t, writer.db); total != 1+5 {
		t.Fatalf("size total after foreign writes = %d", total)
	}

	// Read-only stores can query the boundary but not trim by size.
	reader, err := OpenReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := reader.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 1}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("read-only MaxBytes Trim = %v", err)
	}
	if events, _, err := reader.Read(ctx, offsets[2], 0); err != nil || len(events) != 2 {
		t.Fatalf("read-only Read after MaxBytes = %d events, %v", len(events), err)
	}
}

// A total that overstates the log (its triggers were bypassed) is repaired
// from the scan that discovered it, instead of removing every event.
func TestTrimMaxBytesRepairsAnOverstatedTotal(t *testing.T) {
	ctx := t.Context()
	store := newTrimStore(t)
	offsets := appendSizedTrimEvents(t, store, trimSizes)
	if _, err := store.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 100}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`UPDATE ebu_data_bytes SET bytes = 1000`); err != nil {
		t.Fatal(err)
	}
	if result, err := store.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 6}); err != nil || result.Deleted != 3 || result.TrimmedThrough != offsets[2] {
		t.Fatalf("Trim = %+v, %v", result, err)
	}
	checkSizeTotal(t, store.db)
}

func TestTrimMaxBytesErrors(t *testing.T) {
	ctx := t.Context()
	store := newTrimStore(t)
	appendSizedTrimEvents(t, store, trimSizes)
	if _, err := store.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: -1}); err == nil || !strings.Contains(err.Error(), "MaxBytes must not be negative") {
		t.Fatalf("negative MaxBytes = %v", err)
	}

	// Statement failures inside the transaction roll back.
	installed := createDataBytesTable + "; " + installDataBytes
	for _, tc := range []struct {
		name, breakSQL, restoreSQL string
		want                       string
	}{
		{"create", "CREATE INDEX ebu_data_bytes ON events(type)", "DROP INDEX ebu_data_bytes", "create size table"},
		{"install", createDataBytesTable + "; CREATE TRIGGER no_total BEFORE INSERT ON ebu_data_bytes BEGIN SELECT RAISE(ABORT, 'no'); END",
			"DROP TABLE ebu_data_bytes", "install size total"},
		{"read", createDataBytesTable + "; INSERT INTO ebu_data_bytes VALUES (1, 'garbage')", "DROP TABLE ebu_data_bytes", "read size total"},
		{"scan query", installed + "; ALTER TABLE events RENAME TO events_moved; CREATE VIEW events AS SELECT position, type, timestamp FROM events_moved",
			"DROP VIEW events; ALTER TABLE events_moved RENAME TO events", "scan sizes"},
		{"scan row", "ALTER TABLE events RENAME TO events_moved; CREATE VIEW events AS SELECT 'x' AS position, type, data, timestamp FROM events_moved",
			"DROP VIEW events; ALTER TABLE events_moved RENAME TO events", "scan size: "},
		{"scan step", `ALTER TABLE events RENAME TO events_moved; CREATE VIEW events AS SELECT position, type,
			CASE WHEN position = 2 THEN json_extract('not json', '$') ELSE data END AS data, timestamp FROM events_moved`,
			"DROP VIEW events; ALTER TABLE events_moved RENAME TO events", "malformed JSON"},
		{"repair", "UPDATE ebu_data_bytes SET bytes = 1000; CREATE TRIGGER no_repair BEFORE UPDATE ON ebu_data_bytes BEGIN SELECT RAISE(ABORT, 'no'); END",
			"DROP TRIGGER no_repair; UPDATE ebu_data_bytes SET bytes = (SELECT SUM(octet_length(data)) FROM events)", "repair size total"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := store.db.Exec(tc.breakSQL); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if _, err := store.db.Exec(tc.restoreSQL); err != nil {
					t.Fatal(err)
				}
			}()
			if _, err := store.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 6}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Trim = %v, want %q", err, tc.want)
			}
		})
	}
	if got := trimmedIDs(t, store); got != "e1,e2,e3,e4,e5" {
		t.Fatalf("a failed Trim removed events: %q", got)
	}
}

func TestTrimMaxBytesConcurrentWithAppendsAndReads(t *testing.T) {
	ctx := context.Background()
	store, err := New(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	run := func(fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := fn(); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	n := 0
	run(func() error {
		n++
		_, err := store.Append(ctx, &eventbus.Event{Type: "t", Data: []byte(strings.Repeat("1", 1+n%50)), Timestamp: time.Now(),
			Metadata: map[string]string{"tenant": fmt.Sprint(n % 4)}})
		return err
	})
	run(func() error {
		_, err := store.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 500, MaxEvents: 40, PartitionKey: "tenant", MaxPerPartition: 8})
		return err
	})
	from := eventbus.OffsetOldest
	run(func() error {
		events, next, err := store.Read(ctx, from, 5)
		var trimmed *eventbus.OffsetTrimmedError
		switch {
		case errors.As(err, &trimmed):
			from = trimmed.ResumeFrom
			return nil
		case err != nil:
			return err
		}
		for i := 1; i < len(events); i++ {
			if events[i].Offset <= events[i-1].Offset {
				return fmt.Errorf("offsets out of order: %q after %q", events[i].Offset, events[i-1].Offset)
			}
		}
		from = next
		return nil
	})
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	checkSizeTotal(t, store.db)
	if _, err := store.Trim(ctx, eventbus.RetentionPolicy{MaxBytes: 500}); err != nil {
		t.Fatal(err)
	}
	if total := checkSizeTotal(t, store.db); total > 500 {
		t.Fatalf("size total after a settled Trim = %d", total)
	}
}
