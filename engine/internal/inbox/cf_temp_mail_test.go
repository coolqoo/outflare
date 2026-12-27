package inbox

import (
	"testing"
	"time"

	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
)

func TestCFScanWatermark(t *testing.T) {
	clock := time.Now().UTC().Truncate(time.Millisecond)
	st := cfScan{}
	if anchor := cfAnchor(clock, time.Time{}); anchor != nil {
		t.Fatal("missing Worker Date became a scan anchor")
	}
	st.advance(cftempmail.Page{HasMore: true, NextCursor: "cursor"}, nil)
	if st.cursor != "cursor" || st.since != nil || st.anchor != nil {
		t.Fatalf("missing Date should still allow history pagination: %+v", st)
	}
	st.advance(cftempmail.Page{}, st.anchor)
	if st.cursor != "" || st.since != nil {
		t.Fatal("missing Worker Date advanced watermark")
	}
	anchor := cfAnchor(clock, clock.Add(time.Hour))
	if anchor == nil || anchor.After(clock) {
		t.Fatal("future Worker Date advanced beyond local start")
	}
	st.advance(cftempmail.Page{}, anchor)
	if st.since == nil || st.since.After(clock.Add(-cfOverlap)) {
		t.Fatal("missing overlap")
	}
	lower := *st.since
	old := clock.Add(-time.Hour)
	st.advance(cftempmail.Page{}, &old)
	if !st.since.Equal(lower) {
		t.Fatal("old Worker Date rewound watermark")
	}
}
