package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

var retentionEpoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// appendRetentionEvents appends n events stamped one minute apart from
// retentionEpoch, partitioned by the "p" metadata key using partitionOf.
func appendRetentionEvents(t *testing.T, store *MemoryStore, n int, partitionOf func(int) string) []Offset {
	t.Helper()
	offsets := make([]Offset, n)
	for i := range n {
		event := &Event{
			ID:        fmt.Sprintf("e%d", i+1),
			Type:      "retention",
			Data:      json.RawMessage(fmt.Sprint(i + 1)),
			Timestamp: retentionEpoch.Add(time.Duration(i) * time.Minute),
		}
		if partitionOf != nil {
			if p := partitionOf(i); p != "" {
				event.Metadata = map[string]string{"p": p}
			}
		}
		offset, err := store.Append(context.Background(), event)
		if err != nil {
			t.Fatal(err)
		}
		offsets[i] = offset
	}
	return offsets
}

func retainedIDs(t *testing.T, store *MemoryStore) string {
	t.Helper()
	events, _, err := store.Read(context.Background(), OffsetOldest, 0)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, len(events))
	for i, event := range events {
		ids[i] = event.ID
	}
	return strings.Join(ids, ",")
}

func TestOffsetTrimmedError(t *testing.T) {
	plain := &OffsetTrimmedError{Offset: "5", ResumeFrom: "9"}
	if !errors.Is(plain, ErrOffsetTrimmed) {
		t.Fatal("errors.Is(ErrOffsetTrimmed) = false")
	}
	if got := plain.Error(); got != `eventbus: offset "5" precedes the retained log (resume from "9")` {
		t.Fatalf("Error() = %q", got)
	}
	cause := errors.New("410 gone")
	wrapped := fmt.Errorf("read: %w", &OffsetTrimmedError{Offset: "5", Err: cause})
	var trimmed *OffsetTrimmedError
	if !errors.Is(wrapped, ErrOffsetTrimmed) || !errors.Is(wrapped, cause) || !errors.As(wrapped, &trimmed) {
		t.Fatalf("wrapped error does not match: %v", wrapped)
	}
	if !strings.HasSuffix(trimmed.Error(), ": 410 gone") || trimmed.ResumeFrom != OffsetOldest {
		t.Fatalf("Error() = %q, ResumeFrom = %q", trimmed.Error(), trimmed.ResumeFrom)
	}
}

func TestRetentionPolicyValidate(t *testing.T) {
	for _, tc := range []struct {
		policy RetentionPolicy
		want   string
	}{
		{RetentionPolicy{}, ""},
		{RetentionPolicy{Through: "x", OlderThan: retentionEpoch, MaxEvents: 3, MaxBytes: 10, PartitionKey: "p", MaxPerPartition: 2}, ""},
		{RetentionPolicy{PartitionKey: "p"}, ""},
		{RetentionPolicy{Through: OffsetNewest}, "symbolic"},
		{RetentionPolicy{MaxEvents: -1}, "MaxEvents must not be negative"},
		{RetentionPolicy{MaxPerPartition: -1, PartitionKey: "p"}, "MaxPerPartition must not be negative"},
		{RetentionPolicy{MaxBytes: -1}, "MaxBytes must not be negative"},
		{RetentionPolicy{MaxPerPartition: 1}, "requires PartitionKey"},
	} {
		err := tc.policy.Validate()
		if (tc.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("Validate(%+v) = %v, want %q", tc.policy, err, tc.want)
		}
	}
}

func TestMemoryStoreTrimPrefixRules(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		policy  func(offsets []Offset) RetentionPolicy
		deleted int64
		through int // 1-based ID of the newest removed event; 0 = none
	}{
		{"zero policy", func([]Offset) RetentionPolicy { return RetentionPolicy{} }, 0, 0},
		{"through an event", func(o []Offset) RetentionPolicy { return RetentionPolicy{Through: o[2]} }, 3, 3},
		{"through beyond the tail", func([]Offset) RetentionPolicy { return RetentionPolicy{Through: "99999999999999999999"} }, 6, 6},
		{"older than", func([]Offset) RetentionPolicy {
			return RetentionPolicy{OlderThan: retentionEpoch.Add(2*time.Minute + time.Second)}
		}, 3, 3},
		{"older than everything", func([]Offset) RetentionPolicy { return RetentionPolicy{OlderThan: retentionEpoch.Add(time.Hour)} }, 6, 6},
		{"max events", func([]Offset) RetentionPolicy { return RetentionPolicy{MaxEvents: 2} }, 4, 4},
		{"max events above size", func([]Offset) RetentionPolicy { return RetentionPolicy{MaxEvents: 10} }, 0, 0},
		{"strictest rule wins", func(o []Offset) RetentionPolicy {
			return RetentionPolicy{Through: o[0], OlderThan: retentionEpoch.Add(90 * time.Second), MaxEvents: 5}
		}, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := NewMemoryStore()
			offsets := appendRetentionEvents(t, store, 6, nil)
			result, err := store.Trim(ctx, tc.policy(offsets))
			if err != nil {
				t.Fatal(err)
			}
			wantThrough := OffsetOldest
			if tc.through > 0 {
				wantThrough = offsets[tc.through-1]
			}
			if result.Deleted != tc.deleted || result.TrimmedThrough != wantThrough {
				t.Fatalf("Trim = %+v, want deleted %d through %q", result, tc.deleted, wantThrough)
			}
			var want []string
			for i := tc.through + 1; i <= 6; i++ {
				want = append(want, fmt.Sprintf("e%d", i))
			}
			if got := retainedIDs(t, store); got != strings.Join(want, ",") {
				t.Fatalf("retained %q, want %q", got, strings.Join(want, ","))
			}
		})
	}
}

func TestMemoryStoreTrimAgeStopsAtFirstNewerEvent(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	for i, ts := range []time.Time{{}, retentionEpoch, retentionEpoch.Add(time.Hour), retentionEpoch} {
		if _, err := store.Append(ctx, &Event{ID: fmt.Sprintf("e%d", i+1), Type: "t", Data: json.RawMessage(`1`), Timestamp: ts}); err != nil {
			t.Fatal(err)
		}
	}
	// e4 is old but follows the newer e3: trimming never punches a hole.
	result, err := store.Trim(ctx, RetentionPolicy{OlderThan: retentionEpoch.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if result.Deleted != 2 || retainedIDs(t, store) != "e3,e4" {
		t.Fatalf("Trim = %+v, retained %q", result, retainedIDs(t, store))
	}
}

func TestMemoryStoreTrimPerPartition(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	// Partitions: a b a "" a b "" a
	partitions := []string{"a", "b", "a", "", "a", "b", "", "a"}
	offsets := appendRetentionEvents(t, store, len(partitions), func(i int) string { return partitions[i] })
	result, err := store.Trim(ctx, RetentionPolicy{PartitionKey: "p", MaxPerPartition: 2})
	if err != nil {
		t.Fatal(err)
	}
	// a keeps e5,e8; b keeps e2,e6; the keyless partition keeps e4,e7.
	if result.Deleted != 2 || result.TrimmedThrough != OffsetOldest || retainedIDs(t, store) != "e2,e4,e5,e6,e7,e8" {
		t.Fatalf("Trim = %+v, retained %q", result, retainedIDs(t, store))
	}
	// Partition caps are compaction: readers are not told, offsets are stable.
	events, next, err := store.Read(ctx, offsets[0], 0)
	if err != nil || len(events) != 6 || events[0].Offset != offsets[1] || next != offsets[7] {
		t.Fatalf("Read after partition trim = %d events, next %q, err %v", len(events), next, err)
	}
	// Nothing more to remove.
	if result, err := store.Trim(ctx, RetentionPolicy{PartitionKey: "p", MaxPerPartition: 2}); err != nil || result.Deleted != 0 {
		t.Fatalf("second Trim = %+v, %v", result, err)
	}
	// Prefix rules apply first; partition caps count what remains.
	result, err = store.Trim(ctx, RetentionPolicy{Through: offsets[4], PartitionKey: "p", MaxPerPartition: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.Deleted != 3 || result.TrimmedThrough != offsets[4] || retainedIDs(t, store) != "e6,e7,e8" {
		t.Fatalf("Trim = %+v, retained %q", result, retainedIDs(t, store))
	}
}

func TestMemoryStoreReadsReportTrimmedOffsets(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	offsets := appendRetentionEvents(t, store, 5, nil)
	result, err := store.Trim(ctx, RetentionPolicy{Through: offsets[2]})
	if err != nil {
		t.Fatal(err)
	}

	_, next, err := store.Read(ctx, offsets[1], 0)
	var trimmed *OffsetTrimmedError
	if !errors.As(err, &trimmed) || !errors.Is(err, ErrOffsetTrimmed) {
		t.Fatalf("Read behind the trimmed prefix: err = %v", err)
	}
	if trimmed.Offset != offsets[1] || trimmed.ResumeFrom != result.TrimmedThrough || next != offsets[1] {
		t.Fatalf("trimmed = %+v, next %q", trimmed, next)
	}
	for _, stream := range []bool{false, true} {
		var events []*StoredEvent
		if stream {
			for event, err := range store.ReadStream(ctx, trimmed.ResumeFrom) {
				if err != nil {
					t.Fatal(err)
				}
				events = append(events, event)
			}
		} else if events, _, err = store.Read(ctx, trimmed.ResumeFrom, 0); err != nil {
			t.Fatal(err)
		}
		if len(events) != 2 || events[0].ID != "e4" {
			t.Fatalf("resume from %q (stream %v) = %d events", trimmed.ResumeFrom, stream, len(events))
		}
	}
	for event, err := range store.ReadStream(ctx, offsets[0]) {
		if event != nil || !errors.Is(err, ErrOffsetTrimmed) {
			t.Fatalf("ReadStream behind the trimmed prefix = %v, %v", event, err)
		}
	}
	if events, _, err := store.Read(ctx, OffsetOldest, 0); err != nil || len(events) != 2 {
		t.Fatalf("Read(OffsetOldest) = %d events, %v", len(events), err)
	}
	if events, tail, err := store.Read(ctx, OffsetNewest, 0); err != nil || len(events) != 0 || tail != offsets[4] {
		t.Fatalf("Read(OffsetNewest) = %d events, %q, %v", len(events), tail, err)
	}

	// The prefix boundary never moves back, and offsets are never reused.
	again, err := store.Trim(ctx, RetentionPolicy{Through: offsets[0]})
	if err != nil || again.Deleted != 0 || again.TrimmedThrough != offsets[2] {
		t.Fatalf("Trim behind the boundary = %+v, %v", again, err)
	}
	offset, err := store.Append(ctx, &Event{Type: "t", Data: json.RawMessage(`6`)})
	if err != nil || offset <= offsets[4] {
		t.Fatalf("Append after Trim = %q, %v", offset, err)
	}

	// Removing everything keeps the boundary for readers that were behind it.
	all, err := store.Trim(ctx, RetentionPolicy{MaxEvents: 0, Through: offset})
	if err != nil || all.Deleted != 3 || all.TrimmedThrough != offset {
		t.Fatalf("Trim everything = %+v, %v", all, err)
	}
	if _, _, err := store.Read(ctx, offsets[3], 0); !errors.Is(err, ErrOffsetTrimmed) {
		t.Fatalf("Read from a removed event = %v", err)
	}
	if events, next, err := store.Read(ctx, offset, 0); err != nil || len(events) != 0 || next != offset {
		t.Fatalf("Read from the boundary = %d, %q, %v", len(events), next, err)
	}
}

func TestMemoryStoreTrimRejections(t *testing.T) {
	store := NewMemoryStore()
	if _, err := store.Trim(context.Background(), RetentionPolicy{MaxEvents: -1}); err == nil {
		t.Fatal("invalid policy accepted")
	}
	appendRetentionEvents(t, store, 3, nil)
	for _, through := range []Offset{"zzz", "5", "0000000000000000000x", "000000000000000000001"} {
		if _, err := store.Trim(context.Background(), RetentionPolicy{Through: through}); err == nil || !strings.Contains(err.Error(), "invalid trim offset") {
			t.Fatalf("Trim(Through: %q) = %v", through, err)
		}
	}
	if got := retainedIDs(t, store); got != "e1,e2,e3" {
		t.Fatalf("a rejected Trim removed events: %q", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.Trim(ctx, RetentionPolicy{MaxEvents: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Trim with a cancelled context = %v", err)
	}
}

func TestReplayReportsTrimmedOffsets(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	bus := New(WithStore(store))
	type Ping struct{ N int }
	for i := range 4 {
		if err := TryPublish(bus, Ping{N: i}); err != nil {
			t.Fatal(err)
		}
	}
	events, _, _ := store.Read(ctx, OffsetOldest, 0)
	if _, err := store.Trim(ctx, RetentionPolicy{Through: events[2].Offset}); err != nil {
		t.Fatal(err)
	}
	err := bus.Replay(ctx, events[0].Offset, func(*StoredEvent) error { return nil })
	if !errors.Is(err, ErrOffsetTrimmed) {
		t.Fatalf("Replay from a trimmed offset = %v", err)
	}
	replayed := 0
	if err := bus.Replay(ctx, events[2].Offset, func(*StoredEvent) error { replayed++; return nil }); err != nil || replayed != 1 {
		t.Fatalf("Replay from the boundary = %d, %v", replayed, err)
	}
}

func TestMemoryStoreTrimConcurrentWithAppendAndRead(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = store.Append(ctx, &Event{Type: "t", Data: json.RawMessage(`1`), Metadata: map[string]string{"p": fmt.Sprint(i % 3)}})
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = store.Trim(ctx, RetentionPolicy{MaxEvents: 50, MaxBytes: 40, PartitionKey: "p", MaxPerPartition: 10})
		}
	}()
	go func() {
		defer wg.Done()
		from := OffsetOldest
		for {
			select {
			case <-stop:
				return
			default:
			}
			events, next, err := store.Read(ctx, from, 10)
			var trimmed *OffsetTrimmedError
			switch {
			case errors.As(err, &trimmed):
				from = trimmed.ResumeFrom
			case err != nil:
				t.Error(err)
				return
			default:
				for i := 1; i < len(events); i++ {
					if events[i].Offset <= events[i-1].Offset {
						t.Error("offsets out of order")
					}
				}
				from = next
			}
		}
	}()
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
}

func TestMemoryStoreTrimEmptyValueSharesTheKeylessPartition(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	for i, md := range []map[string]string{nil, {"p": ""}, {"q": "x"}, {"p": "a"}} {
		if _, err := store.Append(ctx, &Event{ID: fmt.Sprintf("e%d", i+1), Type: "t", Data: json.RawMessage(`1`), Metadata: md}); err != nil {
			t.Fatal(err)
		}
	}
	result, err := store.Trim(ctx, RetentionPolicy{PartitionKey: "p", MaxPerPartition: 1})
	if err != nil || result.Deleted != 2 || retainedIDs(t, store) != "e3,e4" {
		t.Fatalf("Trim = %+v, %v, retained %q", result, err, retainedIDs(t, store))
	}
}

// Codex review finding: after Trim removed every event, OffsetNewest must
// resolve to the trim boundary, not OffsetOldest, so a checkpoint taken then
// still detects later gaps.
func TestMemoryStoreNewestAfterTrimmingEverything(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	offsets := appendRetentionEvents(t, store, 3, nil)
	if _, err := store.Trim(ctx, RetentionPolicy{Through: offsets[2]}); err != nil {
		t.Fatal(err)
	}
	_, tail, err := store.Read(ctx, OffsetNewest, 0)
	if err != nil || tail != offsets[2] {
		t.Fatalf("Read(OffsetNewest) = %q, %v; want the boundary %q", tail, err, offsets[2])
	}
	if err := store.SaveOffset(ctx, "reader", OffsetNewest); err != nil {
		t.Fatal(err)
	}
	if saved, _ := store.LoadOffset(ctx, "reader"); saved != offsets[2] {
		t.Fatalf("SaveOffset(OffsetNewest) stored %q", saved)
	}
	more := appendRetentionEvents(t, store, 3, nil)
	if _, err := store.Trim(ctx, RetentionPolicy{Through: more[1]}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Read(ctx, tail, 0); !errors.Is(err, ErrOffsetTrimmed) {
		t.Fatalf("Read from the checkpoint = %v, want ErrOffsetTrimmed", err)
	}
}

// retentionSizes are the Data lengths of the events appendSizedEvents writes.
var retentionSizes = []int{5, 1, 3, 4, 2}

// appendSizedEvents appends one event per size, stamped one minute apart,
// whose Data is that many bytes long. Every third event (from the first) is
// in partition "a", the others in "b".
func appendSizedEvents(t *testing.T, store *MemoryStore, sizes []int) []Offset {
	t.Helper()
	offsets := make([]Offset, len(sizes))
	for i, size := range sizes {
		partition := "b"
		if i%3 == 0 {
			partition = "a"
		}
		offset, err := store.Append(context.Background(), &Event{
			ID: fmt.Sprintf("e%d", i+1), Type: "t", Data: json.RawMessage(strings.Repeat("1", size)),
			Timestamp: retentionEpoch.Add(time.Duration(i) * time.Minute), Metadata: map[string]string{"p": partition},
		})
		if err != nil {
			t.Fatal(err)
		}
		offsets[i] = offset
	}
	return offsets
}

func TestMemoryStoreTrimMaxBytes(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		policy  RetentionPolicy
		through int // 1-based ID of the newest removed event; 0 = none
	}{
		{"exactly the log size", RetentionPolicy{MaxBytes: 15}, 0},
		{"above the log size", RetentionPolicy{MaxBytes: 1 << 62}, 0},
		{"one byte short", RetentionPolicy{MaxBytes: 14}, 1},
		{"exactly the newest two", RetentionPolicy{MaxBytes: 6}, 3},
		{"exactly the newest three", RetentionPolicy{MaxBytes: 9}, 2},
		// e4+e5 = 6 bytes; e3 (3) does not fit in 8, and the smaller, older
		// e2 (1) is not kept to fill the room: the rule removes a prefix.
		{"stops at the first event over the limit", RetentionPolicy{MaxBytes: 8}, 3},
		{"newest event larger than the limit", RetentionPolicy{MaxBytes: 1}, 5},
		{"max events is stricter", RetentionPolicy{MaxBytes: 14, MaxEvents: 2}, 3},
		{"max bytes is stricter than max events", RetentionPolicy{MaxBytes: 6, MaxEvents: 4}, 3},
		{"older than is stricter", RetentionPolicy{MaxBytes: 14, OlderThan: retentionEpoch.Add(90 * time.Second)}, 2},
		{"max bytes is stricter than older than", RetentionPolicy{MaxBytes: 2, OlderThan: retentionEpoch.Add(90 * time.Second)}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := NewMemoryStore()
			offsets := appendSizedEvents(t, store, retentionSizes)
			result, err := store.Trim(ctx, tc.policy)
			if err != nil {
				t.Fatal(err)
			}
			wantThrough := OffsetOldest
			if tc.through > 0 {
				wantThrough = offsets[tc.through-1]
			}
			if result.Deleted != int64(tc.through) || result.TrimmedThrough != wantThrough {
				t.Fatalf("Trim = %+v, want deleted %d through %q", result, tc.through, wantThrough)
			}
			var want []string
			for i := tc.through + 1; i <= len(offsets); i++ {
				want = append(want, fmt.Sprintf("e%d", i))
			}
			if got := retainedIDs(t, store); got != strings.Join(want, ",") {
				t.Fatalf("retained %q, want %q", got, strings.Join(want, ","))
			}
			if tc.through == 0 {
				return
			}
			// A prefix rule: a reader behind it is told where to resume.
			if tc.through > 1 {
				var trimmed *OffsetTrimmedError
				if _, _, err := store.Read(ctx, offsets[0], 0); !errors.As(err, &trimmed) || trimmed.ResumeFrom != wantThrough {
					t.Fatalf("Read behind the boundary = %v", err)
				}
			}
			events, _, err := store.Read(ctx, wantThrough, 0)
			if err != nil || len(events) != len(want) {
				t.Fatalf("Read from the boundary = %d events, %v", len(events), err)
			}
		})
	}
}

func TestMemoryStoreTrimMaxBytesTracksEveryRemoval(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if result, err := store.Trim(ctx, RetentionPolicy{MaxBytes: 1}); err != nil || result.Deleted != 0 || result.TrimmedThrough != OffsetOldest {
		t.Fatalf("Trim on an empty log = %+v, %v", result, err)
	}
	appendSizedEvents(t, store, retentionSizes)
	// The partition cap removes e1, e2 and e3 (9 bytes) and keeps e4 and e5;
	// MaxBytes then counts only what remains: 4+2 = 6.
	if result, err := store.Trim(ctx, RetentionPolicy{PartitionKey: "p", MaxPerPartition: 1}); err != nil || result.Deleted != 3 {
		t.Fatalf("partition Trim = %+v, %v", result, err)
	}
	if got := retainedIDs(t, store); got != "e4,e5" {
		t.Fatalf("retained %q", got)
	}
	if result, err := store.Trim(ctx, RetentionPolicy{MaxBytes: 6}); err != nil || result.Deleted != 0 {
		t.Fatalf("Trim within the limit = %+v, %v", result, err)
	}
	// Prefix removals by other rules are subtracted too.
	more := appendSizedEvents(t, store, []int{3, 3})
	if _, err := store.Trim(ctx, RetentionPolicy{Through: more[0]}); err != nil {
		t.Fatal(err)
	}
	if result, err := store.Trim(ctx, RetentionPolicy{MaxBytes: 3}); err != nil || result.Deleted != 0 || retainedIDs(t, store) != "e2" {
		t.Fatalf("Trim = %+v, %v, retained %q", result, err, retainedIDs(t, store))
	}
	if result, err := store.Trim(ctx, RetentionPolicy{MaxBytes: 2}); err != nil || result.Deleted != 1 || result.TrimmedThrough != more[1] {
		t.Fatalf("Trim everything = %+v, %v", result, err)
	}
	if store.dataBytes != 0 {
		t.Fatalf("size total after removing everything = %d", store.dataBytes)
	}
}
