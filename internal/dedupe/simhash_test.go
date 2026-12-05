package dedupe

import "testing"

func TestSimHashMatchesIdenticalContent(t *testing.T) {
	left := SimHash([]byte("alpha beta gamma"))
	right := SimHash([]byte("<p>alpha beta gamma</p>"))
	if Distance(left, right) != 0 {
		t.Fatalf("distance=%d, want 0", Distance(left, right))
	}
}

func TestDistanceCountsChangedBits(t *testing.T) {
	if got := Distance(0, 0xf); got != 4 {
		t.Fatalf("distance=%d, want 4", got)
	}
}
