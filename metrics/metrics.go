package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Define the custom metrics
var (
	// task_queue_depth: Gauge for the current size of the queue:pending list.
	// Gauges are for values that can go up and down (like queue size).
	TaskQueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "scheduler_task_queue_depth",
		Help: "Current depth of the Redis pending task queue.",
	})

	// task_processing_duration: Histogram to track the distribution of task execution times.
	// Histograms are crucial for understanding latency distribution (P95, P99).
	TaskProcessingDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "scheduler_task_processing_duration_seconds",
		Help: "Time spent processing tasks.",
		// Define custom buckets for tracking: 0.1s, 0.5s, 1s, 3s, 5s, 10s, 30s
		Buckets: []float64{0.1, 0.5, 1.0, 3.0, 5.0, 10.0, 30.0}, 
	})

	// worker_errors_total: Counter for tracking task failures (non-transient errors).
	// Counters only ever increase.
	WorkerErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "scheduler_worker_errors_total",
		Help: "Total number of failed tasks, broken down by error type (e.g., 'exec_fail', 'deserialize_fail').",
	}, []string{"error_type"})
)