package main

import (
	"context"
	"fmt"
	"log"
	"time"
	"net/http"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/go-redis/redis/v8"
	"github.com/heydeepakch/distributed-task-scheduler/config" 
	"github.com/heydeepakch/distributed-task-scheduler/metrics"
	"github.com/heydeepakch/distributed-task-scheduler/proto" 
	"github.com/heydeepakch/distributed-task-scheduler/worker" 
	"github.com/heydeepakch/distributed-task-scheduler/pkg/ratelimiter"
	proto_lib "google.golang.org/protobuf/proto"
)

var ctx = context.Background()

// TaskChannel is the bounded buffer shared by the Dispatcher and Workers
var TaskChannel = make(chan *proto.Task, config.MaxWorkerPoolSize) 

// --- 1. WORKER GOROUTINES ---
// Starts a fixed number of workers to pull jobs from the internal channel
func startWorkers(rdb *redis.Client) {
	fmt.Printf("Starting %d Worker Goroutines...\n", config.MaxWorkerPoolSize)
	for i := 0; i < config.MaxWorkerPoolSize; i++ {
		go func(workerID int) {
			// Each worker runs forever, waiting for a task from the channel
			for task := range TaskChannel {
				handleTask(rdb, workerID, task)
			}
		}(i + 1)
	}
}

// handleTask executes the job and handles the reliable completion signal
func handleTask(rdb *redis.Client, workerID int, task *proto.Task) {
	fmt.Printf("[Worker %d] 🔥 Processing Task ID: %s (Type: %s)\n", workerID, task.Id, task.Type)

	start := time.Now()
	
    // --- STEP 1: DISTRIBUTED RATE LIMITING CHECK ---
	if task.GetType() == "EMAIL_SEND" {
		// Define the rate limit for this downstream service (e.g., 100/minute)
		const (
			limitKey = "rate:email_service"
			limitMax = 100 
			limitWindow = 60 
		)
		
		allowed, currentCount, err := ratelimiter.IsAllowed(ctx, rdb, limitKey, limitMax, limitWindow)
		
		if err != nil {
			log.Printf("[Worker %d] Rate Limiter ERROR for Task %s: %v. Allowing to proceed to avoid deadlock.", workerID, task.Id, err)
			// In production, a rate limiter failure should be treated as a hard failure.
		} else if !allowed {
			// CRITICAL DENIAL LOGIC:
			log.Printf("[Worker %d] 🛑 RATE LIMIT DENIED for Task %s. Count: %d/%d. Skipping execution.", 
				workerID, task.Id, currentCount, limitMax)

			// 1. The task remains in the 'queue:processing' list.
			// 2. The worker sleeps briefly to avoid tight loop on rate limit failure.
			time.Sleep(1 * time.Second) 
            
			// 3. The function returns, and the task stays in the processing queue.
			// 4. THE REAPER will eventually check the 'queue:processing' list after the
			//    ReaperTimeout and move the task back to 'queue:pending' for a retry 
			//    by a different worker. This is the correct, reliable flow.
			return 
		}
	}
    
    // --- STEP 2: EXECUTE WORK (Only if not rate-limited or limit doesn't apply) ---
	err := worker.ExecuteTask(task)

	duration := time.Since(start)
	metrics.TaskProcessingDuration.Observe(duration.Seconds())

	// --- STEP 3: TASK COMPLETION/RELIABILITY LOGIC ---
    // This part remains mostly the same as Stage 3, but is only executed on successful completion.
	if err != nil {
		log.Printf("[Worker %d] ❌ Task ID %s FAILED execution: %v. Will be reaped for retry.", workerID, task.Id, err)
		// The task remains in the processing queue; the Reaper will handle it.
	} else {
		// CRITICAL: Successfully processed. Remove the task from the PROCESSING queue.
		taskData, _ := proto_lib.Marshal(task) // Re-serialize to match stored data
		count, lremErr := rdb.LRem(ctx, config.ProcessingQueue, 1, taskData).Result() 
		
		if lremErr != nil || count == 0 {
			log.Printf("[Worker %d] LREM ERROR/WARNING for Task %s: %v, count: %d", workerID, task.Id, lremErr, count)
		} else {
			fmt.Printf("[Worker %d] ✅ Task %s COMPLETED and safely removed from PROCESSING queue.\n", workerID, task.Id)
		}
	}
}

// updateQueueMetrics periodically checks Redis for queue depth and updates the Gauge.
func updateQueueMetrics(rdb *redis.Client) {
	ticker := time.NewTicker(5 * time.Second) // Check every 5 seconds
	defer ticker.Stop()

	for range ticker.C {
		// LLen gets the length of the list (O(1) operation in Redis)
		depth, err := rdb.LLen(ctx, config.PendingQueue).Result()
		if err != nil {
			log.Printf("Error getting queue depth from Redis: %v", err)
			continue
		}
		// Set the Prometheus Gauge value
		metrics.TaskQueueDepth.Set(float64(depth))
	}
}

// --- 2. DISPATCHER GOROUTINE ---
// Pulls tasks from Redis and sends them to the internal channel
func dispatcher(rdb *redis.Client) {
	fmt.Println("Dispatcher started. Pulling tasks from Redis...")
	for {
		// A. CRITICAL: Atomic Claim using RPOPLPUSH
		// This moves a task from the pending queue to the processing queue.
		// It blocks until a task is available (like BRPop).
		result, err := rdb.BRPopLPush(ctx, config.PendingQueue, config.ProcessingQueue, 0).Result() 

		if err != nil {
			if err == redis.Nil {
				// Should not happen with a 0 timeout, but good practice
				continue
			}
			log.Printf("Error claiming task from Redis: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		// B. Deserialize the claimed task
		task := &proto.Task{}
		err = proto_lib.Unmarshal([]byte(result), task)
		
		if err != nil {
			log.Printf("ERROR: Failed to deserialize task. Moving on. Data: %s", result)
			// A dead task. In a real system, move this bad data to DLQ.
			continue
		}
		
		// C. Send to the Bounded Channel (The Throttling Mechanism)
		// This send operation blocks if TaskChannel is full, automatically limiting Redis access.
		TaskChannel <- task 

		fmt.Printf("Dispatcher: Task %s claimed and queued to internal pool. Queue size: %d/%d\n", 
			task.Id, len(TaskChannel), config.MaxWorkerPoolSize)
	}
}

// --- 3. REAPER GOROUTINE ---
// Scans the processing queue for tasks older than the timeout and moves them back.
func reaper(rdb *redis.Client) {
	fmt.Println("Reaper process started. Scanning for zombie tasks...")
	
	// Create a Ticker to run the cleanup periodically
	ticker := time.NewTicker(config.ReaperInterval)
	defer ticker.Stop()

	for range ticker.C {
		fmt.Println("[Reaper] Scanning processing queue for stale tasks...")

        // CRITICAL: We need a safe way to iterate and check items in the processing queue.
        // For simplicity *without* adding complex metadata management, we'll assume 
        // that anything in the queue for the ReaperInterval is a potential zombie
        // that needs to be moved back to prevent starvation, relying on the fact
        // that our workers run much faster than the ReaperInterval.
        
        // In a real, production environment, you would use a Redis sorted set (ZADD)
        // indexed by the task's start time for efficient scanning, but for this 
        // implementation, we will use RPOPLPUSH repeatedly to iterate the whole list.
        
        // Attempt to move one item from processing back to pending.
        // If the task is fresh, the worker will likely re-claim it before the next tick.
        
        result, err := rdb.RPopLPush(ctx, config.ProcessingQueue, config.PendingQueue).Result()
        
        if err == redis.Nil {
            // Processing queue is empty, nothing to reap.
            // fmt.Println("[Reaper] Processing queue is clear.")
            continue
        }
        if err != nil {
            log.Printf("[Reaper] ERROR during RPopLPush: %v", err)
            continue
        }

        // The task data (result) was moved back to the pending queue.
        task := &proto.Task{}
		// We try to deserialize just for logging/status purposes
		if proto_lib.Unmarshal([]byte(result), task) == nil {
            fmt.Printf("[Reaper] ⚠️ ZOMBIE REAPED: Task %s moved back to %s for retry.\n", 
                task.Id, config.PendingQueue)
        } else {
            fmt.Printf("[Reaper] ⚠️ ZOMBIE REAPED: Unknown task moved back to %s for retry.\n", config.PendingQueue)
        }
	}
}


// startMetricsServer exposes Prometheus metrics on a separate port.
func startMetricsServer() {
	http.Handle("/metrics", promhttp.Handler())
	// Use a non-default port (e.g., 9090) so it doesn't conflict with the main API server.
	fmt.Println("Metrics server listening on :9090")
	log.Fatal(http.ListenAndServe(":9090", nil))
}

func main() {
	fmt.Println("--- Starting Distributed Task Scheduler Worker Node ---")

	rdb := redis.NewClient(&redis.Options{Addr: config.RedisAddress})
	_, err := rdb.Ping(ctx).Result()
	if err != nil {
		log.Fatalf("Could not connect to Redis: %v", err)
	}
	fmt.Println("Successfully connected to Redis.")

	go startMetricsServer()
	go updateQueueMetrics(rdb)

	// 1. Start all the Worker Goroutines
	startWorkers(rdb)

	// 2. Start the Dispatcher Goroutine (the task feeder)
	dispatcher(rdb) 

	// 3. Start the Reaper Goroutine
	go reaper(rdb)

	

	// 4. Block the main goroutine indefinitely to keep the application running
    select {}
}