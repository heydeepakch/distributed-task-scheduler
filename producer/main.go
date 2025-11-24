package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/heydeepakch/distributed-task-scheduler/proto" 
	proto_lib "google.golang.org/protobuf/proto"
	"github.com/google/uuid"
)

const (
	RedisAddress = "localhost:6379"
	PendingQueue = "queue:pending"
)

var ctx = context.Background()

func main() {
	fmt.Println("--- Starting Producer Node (API Server) ---")

	// 1. Initialize Redis Client
	rdb := redis.NewClient(&redis.Options{
		Addr: RedisAddress,
	})
	
	_, err := rdb.Ping(ctx).Result()
	if err != nil {
		log.Fatalf("Could not connect to Redis: %v", err)
	}

	// 2. Loop to simulate client task submissions
	for i := 1; i <= 10; i++ {
		// A. Create the Task
		taskId := uuid.New().String()
		newTask := &proto.Task{
			Id:   taskId,
			Type: "REPORT_GENERATION",
			Payload:      []byte(fmt.Sprintf(`{"user_id": %d, "report_type": "Q3"}`, i)),
			SubmittedAt:  time.Now().Unix(),
		}

		// B. Serialize to Bytes
		taskData, err := proto_lib.Marshal(newTask)
		if err != nil {
			log.Fatalf("Failed to serialize task: %v", err)
		}

		// C. Enqueue (LPUSH: Left Push - puts it at the head of the list)
		err = rdb.LPush(ctx, PendingQueue, taskData).Err()
		if err != nil {
			log.Printf("ERROR: Failed to push task %s to queue: %v", taskId, err)
		} else {
			fmt.Printf("Producer: 🚀 Task %s submitted successfully to Redis! (Asynchronous)\n", taskId)
		}

		// Wait briefly before submitting the next task
		time.Sleep(50 * time.Millisecond)
	}

	fmt.Println("Producer: All tasks submitted. Shutting down.")
}