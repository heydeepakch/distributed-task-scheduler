package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/heydeepakch/distributed-task-scheduler/config" 
	"github.com/heydeepakch/distributed-task-scheduler/proto" 
	"github.com/heydeepakch/distributed-task-scheduler/worker" 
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
	
	// Execute the simulated work
	err := worker.ExecuteTask(task)

	// --- Task Completion/Reliability Logic ---
	if err != nil {
		log.Printf("[Worker %d] ❌ Task ID %s FAILED. Moving back to PENDING (Simplified).\n", workerID, task.Id)
		// TODO: In a real system, implement retry logic, not just push back
		// A proper recovery service (Reaper) should handle moving tasks back.
		
	} else {
		// CRITICAL: Successfully processed. Now, remove the task from the PROCESSING queue.
		// We use LREM to delete the specific task data from the list.
		// Note: We use the raw, serialized task data for LREM.
		
		taskData, _ := proto_lib.Marshal(task) // Re-serialize to match stored data
		
		// The LREM command is O(N), but necessary to remove a specific item from the list.
		count, lremErr := rdb.LRem(ctx, config.ProcessingQueue, 1, taskData).Result() 
		
		if lremErr != nil {
			log.Printf("[Worker %d] LREM ERROR for Task %s: %v", workerID, task.Id, lremErr)
		} else if count == 0 {
			// This should ideally not happen. It means the task wasn't in the processing queue.
			log.Printf("[Worker %d] WARNING: Task %s not found in PROCESSING queue (might be a zombie/already reaped).", workerID, task.Id)
		} else {
			fmt.Printf("[Worker %d] ✅ Task %s COMPLETED and safely removed from PROCESSING queue.\n", workerID, task.Id)
		}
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

func main() {
	fmt.Println("--- Starting Distributed Task Scheduler Worker Node ---")

	rdb := redis.NewClient(&redis.Options{Addr: config.RedisAddress})
	_, err := rdb.Ping(ctx).Result()
	if err != nil {
		log.Fatalf("Could not connect to Redis: %v", err)
	}
	fmt.Println("Successfully connected to Redis.")

	// 1. Start all the Worker Goroutines
	startWorkers(rdb)

	// 2. Start the Dispatcher Goroutine (the task feeder)
	dispatcher(rdb) 
	
	// Note: The dispatcher loop is infinite, so this main function won't exit gracefully yet.
}