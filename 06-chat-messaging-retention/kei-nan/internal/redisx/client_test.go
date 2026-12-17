package redisx

import "testing"

func TestScanCompactionCycles(t *testing.T) {
	for _, tc := range []struct {
		name string
		info string
		want int64
	}{
		{"current", "search_disk_text_inverted_index:compaction_cycles_total=7", 7},
		{"legacy", "search_disk_text_inverted_index:compaction_total_cycles=9", 9},
		{"current zero wins", "compaction_cycles_total=0,compaction_total_cycles=9", 0},
		{"absent", "search_disk_usage:100", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := scanCompactionCycles(tc.info); got != tc.want {
				t.Fatalf("got %d, want %d", got, tc.want)
			}
		})
	}
}
