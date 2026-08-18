package taskq

import (
	"math/rand/v2"
	"testing"
)

func TestWeightedOrderContainsEveryQueueOnce(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	queues := []string{"critical", "default", "low"}
	weights := []int{6, 3, 1}
	for i := 0; i < 100; i++ {
		order := weightedOrder(rng, queues, weights)
		if len(order) != len(queues) {
			t.Fatalf("order %v has wrong length", order)
		}
		seen := make(map[string]bool)
		for _, q := range order {
			if seen[q] {
				t.Fatalf("queue %q appears twice in %v", q, order)
			}
			seen[q] = true
		}
	}
}

func TestWeightedOrderRespectsWeights(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 7))
	queues := []string{"critical", "default", "low"}
	weights := []int{6, 3, 1}

	const rounds = 20000
	first := make(map[string]int)
	for i := 0; i < rounds; i++ {
		first[weightedOrder(rng, queues, weights)[0]]++
	}
	// Expected first-position shares: 60% / 30% / 10%. Allow ±3 points.
	for q, want := range map[string]float64{"critical": 0.6, "default": 0.3, "low": 0.1} {
		got := float64(first[q]) / rounds
		if got < want-0.03 || got > want+0.03 {
			t.Errorf("queue %q first-position share = %.3f, want ~%.2f", q, got, want)
		}
	}
	// No starvation: every queue must reach the front sometimes.
	for _, q := range queues {
		if first[q] == 0 {
			t.Errorf("queue %q never reached the front of the fetch order", q)
		}
	}
}

func TestWeightedOrderSingleQueue(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 1))
	order := weightedOrder(rng, []string{"default"}, []int{1})
	if len(order) != 1 || order[0] != "default" {
		t.Fatalf("got %v, want [default]", order)
	}
}

func TestQueueSlicesSortedAndMatched(t *testing.T) {
	names, weights := queueSlices(map[string]int{"low": 1, "critical": 6, "default": 3})
	wantNames := []string{"critical", "default", "low"}
	wantWeights := []int{6, 3, 1}
	for i := range wantNames {
		if names[i] != wantNames[i] || weights[i] != wantWeights[i] {
			t.Fatalf("queueSlices = %v %v, want %v %v", names, weights, wantNames, wantWeights)
		}
	}
}
