package taskq

import (
	"testing"
	"time"
)

func TestExpBackoffGrowsExponentially(t *testing.T) {
	// With r=1 (max jitter) the delay is exactly base*2^n until the cap.
	cases := []struct {
		n    int
		want time.Duration
	}{
		{0, 2 * time.Second},
		{1, 4 * time.Second},
		{2, 8 * time.Second},
		{3, 16 * time.Second},
		{8, 512 * time.Second},
	}
	for _, c := range cases {
		if got := expBackoff(c.n, 1); got != c.want {
			t.Errorf("expBackoff(%d, 1) = %v, want %v", c.n, got, c.want)
		}
	}
}

func TestExpBackoffCapped(t *testing.T) {
	for _, n := range []int{10, 20, 100, 1 << 20} {
		if got := expBackoff(n, 1); got != backoffMax {
			t.Errorf("expBackoff(%d, 1) = %v, want cap %v", n, got, backoffMax)
		}
	}
}

func TestExpBackoffJitterBounds(t *testing.T) {
	// For any jitter r in [0,1), the delay must stay within [d/2, d].
	for _, n := range []int{0, 1, 3, 7, 12} {
		full := expBackoff(n, 1)
		for _, r := range []float64{0, 0.25, 0.5, 0.75, 0.999} {
			got := expBackoff(n, r)
			if got < full/2 || got > full {
				t.Errorf("expBackoff(%d, %v) = %v, want within [%v, %v]", n, r, got, full/2, full)
			}
		}
	}
}

func TestExpBackoffNegativeAttempt(t *testing.T) {
	if got := expBackoff(-5, 1); got != backoffBase {
		t.Errorf("expBackoff(-5, 1) = %v, want %v", got, backoffBase)
	}
}

func TestDefaultRetryDelayWithinBounds(t *testing.T) {
	for i := 0; i < 1000; i++ {
		d := DefaultRetryDelay(2, nil, nil)
		if d < 4*time.Second || d > 8*time.Second {
			t.Fatalf("DefaultRetryDelay(2) = %v, want within [4s, 8s]", d)
		}
	}
}
