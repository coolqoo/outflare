package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
)

// A local Worker fixture implements the b36b10e list contract, including its
// (received_at DESC,rowid ASC) cursor and strictly greater-than since filter.
func TestCFTempMailIncremental(t *testing.T) {
	ctx := context.Background()
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brand := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Keyset", "handle": "keyset"})["id"].(string)
	const addr = "inbox@example.test"
	type row struct {
		n    int
		date time.Time
	}
	var mu sync.Mutex
	var rows []row
	dates := map[int]time.Time{}
	add := func(n int, date time.Time) {
		mu.Lock()
		defer mu.Unlock()
		for i := 0; i < n; i++ {
			k := len(rows) + 1
			rows = append(rows, row{k, date})
			dates[k] = date
		}
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	add(1, now.Add(48*time.Hour))   // old sender-supplied future Date
	add(64, now.Add(-24*time.Hour)) // same-millisecond cursor tie
	ext := func(n int) string { return fmt.Sprintf("65300000-0000-4000-8000-%012d", n) }
	item := func(r row) map[string]any {
		return map[string]any{"id": ext(r.n), "address": "forwarded@example.com", "toAddress": addr, "sender": "Writer <writer@example.test>", "subject": fmt.Sprintf("Fixture %d", r.n), "receivedAt": r.date.Format(time.RFC3339Nano), "isRead": false, "textBody": "synthetic fixture"}
	}
	type call struct{ since, cursor string }
	var calls []call
	var rateCursor, incompatible bool
	apiKey := "fixture"
	var blockID int
	var blockEntered, blockRelease chan struct{}
	details := map[int]int{}
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer "+apiKey {
			t.Error("unexpected Worker request")
			w.WriteHeader(403)
			return
		}
		if r.URL.Path != "/api/emails" {
			var n int
			if _, err := fmt.Sscanf(strings.TrimPrefix(r.URL.Path, "/api/emails/"), "65300000-0000-4000-8000-%d", &n); err != nil {
				t.Error("invalid detail ID")
				w.WriteHeader(400)
				return
			}
			details[n]++
			if n == blockID {
				blockID = 0
				entered, release := blockEntered, blockRelease
				close(entered)
				mu.Unlock()
				<-release
				mu.Lock()
			}
			d, ok := dates[n]
			if !ok {
				w.WriteHeader(404)
				return
			}
			got := item(row{n, d})
			// A list-authorized row whose DETAIL To header is wrong cannot
			// be imported. A deleted row (404) must not stall the cursor.
			if n == 3 {
				got["toAddress"] = "other@example.test"
			}
			if n == 4 {
				w.WriteHeader(404)
				return
			}
			json.NewEncoder(w).Encode(got)
			return
		}
		q := r.URL.Query()
		if q.Get("pageSize") == "1" {
			json.NewEncoder(w).Encode(map[string]any{"page": 1, "pageSize": 1, "total": 0, "totalPages": 0, "hasMore": false, "nextCursor": nil, "items": []any{}})
			return
		}
		if q.Get("to_address") != addr || q.Get("includeTotal") != "0" || q.Has("address") || q.Has("page") || q.Get("pageSize") != "20" {
			t.Error("expected scoped keyset request")
		}
		c := call{q.Get("since"), q.Get("cursor")}
		calls = append(calls, c)
		if incompatible {
			// A legacy Worker ignores cursor and since. Its offset-only
			// response is rejected, never fed to the importer.
			json.NewEncoder(w).Encode(map[string]any{"page": 1, "pageSize": 20, "total": 1, "totalPages": 1, "items": []any{item(rows[len(rows)-1])}})
			return
		}
		if rateCursor && c.cursor != "" {
			rateCursor = false
			w.WriteHeader(429)
			return
		}
		var since time.Time
		if c.since != "" {
			var err error
			since, err = time.Parse(time.RFC3339Nano, c.since)
			if err != nil {
				t.Error("invalid since")
				w.WriteHeader(400)
				return
			}
		}
		prev := row{}
		var page any = 1
		if c.cursor != "" {
			n, err := strconv.Atoi(strings.TrimPrefix(c.cursor, "cursor_"))
			if err != nil || dates[n].IsZero() {
				t.Error("invalid opaque fixture cursor")
				w.WriteHeader(400)
				return
			}
			prev = row{n, dates[n]}
			page = nil
		}
		var selected []row
		for _, r := range rows {
			if !r.date.After(since) {
				continue
			}
			if prev.n != 0 && (r.date.After(prev.date) || r.date.Equal(prev.date) && r.n <= prev.n) {
				continue
			}
			selected = append(selected, r)
		}
		sort.Slice(selected, func(i, j int) bool {
			a, b := selected[i], selected[j]
			return a.date.After(b.date) || a.date.Equal(b.date) && a.n < b.n
		})
		more := len(selected) > 20
		var next any
		var total, totalPages any
		if more {
			selected = selected[:20]
			next = fmt.Sprintf("cursor_%d", selected[19].n)
		} else if c.cursor == "" {
			total = len(selected)
			totalPages = (len(selected) + 19) / 20
		}
		res := []any{}
		for _, r := range selected {
			got := item(r)
			// Untrusted list may include mail with the shared forwarding
			// envelope but a wrong To; do not even request its body.
			if r.n == 2 {
				got["toAddress"] = "other@example.test"
			}
			res = append(res, got)
		}
		json.NewEncoder(w).Encode(map[string]any{"page": page, "pageSize": 20, "total": total, "totalPages": totalPages, "hasMore": more, "nextCursor": next, "items": res})
	}))
	defer worker.Close()
	e.integrations.Client.BaseURLs[cftempmail.ID] = worker.URL
	it := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": cftempmail.ID, "brand_id": brand, "credentials": map[string]string{"origin": "https://worker.example.test", "api_key": "fixture"}})["id"].(string)
	box := owner.must(201, "POST", base+"/cf-temp-mail/"+it+"/mailboxes", map[string]any{"brand_id": brand, "recipient": addr})["mailbox_id"].(string)
	type state struct {
		since  *time.Time
		cursor string
		anchor *time.Time
		rev    int64
	}
	readState := func() state {
		t.Helper()
		var st state
		if err := e.pool.QueryRow(ctx, `SELECT scan_since,scan_cursor,scan_started_at,sync_revision FROM cf_temp_mail_sync WHERE mailbox_id=$1`, box).Scan(&st.since, &st.cursor, &st.anchor, &st.rev); err != nil {
			t.Fatal(err)
		}
		return st
	}
	run := func(want int, wantErr bool) {
		t.Helper()
		n, err := e.sync.Sync(ctx, ws, box)
		if n != want || (err != nil) != wantErr {
			t.Fatalf("sync %d %v, want %d error=%v", n, err, want, wantErr)
		}
	}
	// Successful head + failed continuation leaves exact saved cursor; no
	// high-water advancement on a rate limit. A later sweep resumes it.
	mu.Lock()
	rateCursor = true
	mu.Unlock()
	run(17, true)
	st := readState()
	if st.since != nil || st.cursor != "cursor_20" || st.anchor == nil {
		t.Fatalf("bad retained state: %+v", st)
	}
	firstAnchor := *st.anchor
	add(1, now) // mail arrived ahead of continuation; the new head finds it
	run(21, false)
	st = readState()
	if st.since != nil || st.cursor != "cursor_40" || st.anchor == nil || !st.anchor.Equal(firstAnchor) {
		t.Fatalf("scan lower/anchor advanced early: %+v", st)
	}
	run(20, false)
	run(5, false) // finish 65 historical rows with 3 intentionally excluded
	st = readState()
	if st.since == nil || st.cursor != "" || st.anchor != nil || st.since.After(now) || st.since.Before(now.Add(-6*time.Minute)) {
		t.Fatalf("unsafe completed watermark: %+v", st)
	}
	lower := *st.since
	run(0, false) // only near-recent and future-dated row, no historical scan
	mu.Lock()
	if details[2] != 0 || details[1] != 1 || details[65] != 1 {
		t.Errorf("wrong detail calls: %v", details)
	}
	recent := calls[len(calls)-1]
	mu.Unlock()
	if recent.since == "" {
		t.Fatal("incremental since missing after backfill")
	}

	add(60, now.Add(time.Second)) // burst exceeds two-page budget
	run(39, false)                // future row shares head; visible recent rows sorted after burst
	st = readState()
	if st.cursor == "" || st.since == nil || st.since.Before(lower) {
		t.Fatalf("lost burst continuation: %+v", st)
	}
	frozen := *st.since
	add(1, now.Add(2*time.Second))
	run(21, false)
	st = readState()
	if st.since == nil || !st.since.Equal(frozen) || st.cursor == "" {
		t.Fatalf("incremental watermark moved before final page: %+v", st)
	}
	run(1, false)
	st = readState()
	if st.cursor != "" || st.since == nil {
		t.Fatalf("unfinished burst: %+v", st)
	}
	run(0, false)
	var count int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM inbound_messages WHERE mailbox_id=$1`, box).Scan(&count); err != nil || count != 124 {
		t.Fatalf("imported %d, want 124 distinct; %v", count, err)
	}

	// Legacy response is an explicit incompatibility, not an offset fallback
	// or input to the importer. No progress may change.
	before := readState()
	mu.Lock()
	incompatible = true
	mu.Unlock()
	add(1, now.Add(3*time.Second))
	run(0, true)
	after := readState()
	if before.rev != after.rev || before.cursor != after.cursor || !before.since.Equal(*after.since) {
		t.Fatal("incompatible response advanced state")
	}
	var reason string
	if err := e.pool.QueryRow(ctx, `SELECT sync_error FROM mailboxes WHERE id=$1`, box).Scan(&reason); err != nil || !strings.Contains(reason, "Upgrade") {
		t.Fatalf("missing incompatible error: %q %v", reason, err)
	}
	// A mailbox pause after a detail GET but before transaction commit must
	// reject both fetched content and progress. Resume can replay that row.
	type syncResult struct {
		n   int
		err error
	}
	block := func(id int) (<-chan struct{}, func(), <-chan syncResult) {
		mu.Lock()
		blockID = id
		blockEntered, blockRelease = make(chan struct{}), make(chan struct{})
		entered, release := blockEntered, blockRelease
		mu.Unlock()
		result := make(chan syncResult, 1)
		go func() { n, err := e.sync.Sync(ctx, ws, box); result <- syncResult{n, err} }()
		var once sync.Once
		return entered, func() { once.Do(func() { close(release) }) }, result
	}
	waitEntered := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("blocked detail not reached")
		}
	}
	waitResult := func(ch <-chan syncResult) syncResult {
		t.Helper()
		select {
		case r := <-ch:
			return r
		case <-time.After(10 * time.Second):
			t.Fatal("sync did not stop")
			return syncResult{}
		}
	}
	mu.Lock()
	incompatible = false
	mu.Unlock()
	entered, release, result := block(128)
	defer release()
	waitEntered(entered)
	owner.must(200, "PATCH", base+"/mailboxes/"+box, map[string]any{"status": "paused"})
	release()
	if r := waitResult(result); r.err != nil || r.n != 0 {
		t.Fatalf("stale paused sync: %+v", r)
	}
	paused := readState()
	if paused.rev != before.rev || paused.cursor != before.cursor {
		t.Fatal("paused sync committed progress")
	}
	owner.must(200, "PATCH", base+"/mailboxes/"+box, map[string]any{"status": "active"})
	run(1, false)

	// A second concurrent sweep can finish first; the stale fetch may not
	// overwrite its newer scan cursor/watermark or duplicate import.
	add(1, now.Add(4*time.Second))
	entered, release, result = block(129)
	defer release()
	waitEntered(entered)
	run(1, false)
	completed := readState()
	release()
	if r := waitResult(result); r.err != nil || r.n != 0 {
		t.Fatalf("stale concurrent sync: %+v", r)
	}
	final := readState()
	if final.rev != completed.rev || final.cursor != completed.cursor || !final.since.Equal(*completed.since) {
		t.Fatal("stale sync overwrote newer state")
	}

	// Replacing a read key may select a different Worker DB at the same
	// origin. Its old unseen rows must not inherit the previous watermark.
	// Ordinary connection edits do not discard a healthy scan.
	owner.must(200, "PATCH", base+"/integrations/"+it, map[string]any{"name": "Renamed Worker"})
	renamed := readState()
	if renamed.rev != final.rev || !renamed.since.Equal(*final.since) {
		t.Fatal("ordinary rename reset incremental state")
	}
	add(1, now.Add(-72*time.Hour))
	run(0, false) // older than the existing since
	mu.Lock()
	apiKey = "fixture-replacement"
	mu.Unlock()
	owner.must(200, "PATCH", base+"/integrations/"+it, map[string]any{"credentials": map[string]string{"origin": "https://worker.example.test", "api_key": "fixture-replacement"}})
	reset := readState()
	if reset.since != nil || reset.cursor != "" || reset.anchor != nil {
		t.Fatalf("replacement credentials inherited scan: %+v", reset)
	}
	imported := 0
	for i := 0; i < 12; i++ {
		n, err := e.sync.Sync(ctx, ws, box)
		if err != nil {
			t.Fatal(err)
		}
		imported += n
		if readState().cursor == "" {
			break
		}
	}
	if imported != 1 || readState().since == nil {
		t.Fatalf("new Worker DB history not revisited: imported %d", imported)
	}
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM inbound_messages WHERE mailbox_id=$1`, box).Scan(&count); err != nil || count != 127 {
		t.Fatalf("reconnect moved or duplicated historical messages: %d %v", count, err)
	}

}
