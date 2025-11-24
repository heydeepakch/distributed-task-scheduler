package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/heydeepakch/distributed-task-scheduler/proto" 
	"github.com/heydeepakch/distributed-task-scheduler/worker" 
	proto_lib "google.golang.org/protobuf/proto" 
)

const (
	RedisAddress = "localhost:6379"
	PendingQueue = "queue:pending"
)

var ctx = context.Background()

func main() {
	fmt.Println("--- Starting Worker Node (Consumer) ---")

	// 1. Initialize Redis Client
	rdb := redis.NewClient(&redis.Options{
		Addr: RedisAddress,
		Password: "", // no password set
		DB:       0,  // use default DB
	})

	// Check connection
	_, err := rdb.Ping(ctx).Result()
	if err != nil {
		log.Fatalf("Could not connect to Redis: %v", err)
	}
	fmt.Println("Successfully connected to Redis at", RedisAddress)

	// 2. Main Consumer Loop
	for {
		// BRPOP: Blocking Right Pop. It waits forever (0) until an item appears in PendingQueue.
		// It returns the list name and the task data (value).
		result, err := rdb.BRPop(ctx, 0, PendingQueue).Result()
		
		if err != nil {
			log.Printf("Error pulling from queue: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		// The result contains [listName, taskData]. We need the task data (index 1).
		taskData := result[1] 

		// 3. Deserialize the Task
		task := &proto.Task{}
		err = proto_lib.Unmarshal([]byte(taskData), task)

		if err != nil {
			log.Printf("ERROR: Failed to deserialize task: %v. Data: %s", err, taskData)
			// Crucially, in a real system, we'd move this to a Dead-Letter Queue (DLQ)
			continue 
		}

		// 4. Execute the Work
		// For now, we call the synchronous executor function
		err = worker.ExecuteTask(task)

		if err != nil {
			// In this simple setup, the task is considered done, but we'd handle retries here
			log.Printf("Task ID %s FAILED execution: %v", task.Id, err)
		}
		// Notice: With BRPOP, the task is gone from Redis *before* execution starts.
		// This is simple but UNRELIABLE (Stage 3 fixes this!)
	}
}