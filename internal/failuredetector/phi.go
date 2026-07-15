package failuredetector

import (
	"math"
)

// Window is a fixed-capacity circular buffer for heartbeat intervals.
type Window struct {
	samples  []float64
	head     int
	tail     int
	count    int
	capacity int
}

// NewWindow creates a new fixed-capacity interval window.
func NewWindow(capacity int) *Window {
	if capacity <= 0 {
		capacity = 1
	}
	return &Window{samples: make([]float64, capacity), capacity: capacity}
}

// Add inserts an interval sample and evicts oldest when full.
func (w *Window) Add(intervalMs float64) {
	w.samples[w.tail] = intervalMs
	w.tail = (w.tail + 1) % w.capacity
	if w.count == w.capacity {
		w.head = (w.head + 1) % w.capacity
		return
	}
	w.count++
}

// Mean returns the sample mean.
func (w *Window) Mean() float64 {
	if w.count == 0 {
		return 0
	}
	var total float64
	for i := 0; i < w.count; i++ {
		total += w.samples[(w.head+i)%w.capacity]
	}
	return total / float64(w.count)
}

// Variance returns the sample variance.
func (w *Window) Variance() float64 {
	if w.count == 0 {
		return 0
	}
	mean := w.Mean()
	var total float64
	for i := 0; i < w.count; i++ {
		d := w.samples[(w.head+i)%w.capacity] - mean
		total += d * d
	}
	return total / float64(w.count)
}

// StdDev returns the standard deviation.
func (w *Window) StdDev() float64 {
	return math.Sqrt(w.Variance())
}

// Phi computes phi accrual value based on an exponential distribution CDF.
func (w *Window) Phi(timeSinceLastMs float64) float64 {
	if w.count == 0 {
		return 0
	}
	mean := w.Mean()
	if mean <= 0 {
		return 20
	}
	cdf := 1 - math.Exp(-timeSinceLastMs/mean)
	v := -math.Log10(math.Max(1-cdf, 1e-20))
	if v < 0 {
		return 0
	}
	if v > 20 {
		return 20
	}
	return v
}
