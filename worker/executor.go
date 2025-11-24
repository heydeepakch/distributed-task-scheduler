package worker

import (
	"fmt"
	"time"
	"github.com/heydeepakch/distributed-task-scheduler/proto" 

	// We use an underscore to import the generated file for the struct definition
	_ "github.com/heydeepakch/distributed-task-scheduler/proto" 
)

// ExecuteTask simulates running the actual business logic of a task.
func ExecuteTask(t *proto.Task) error {
	// 1. Log Start
	fmt.Printf("[Worker] Starting Task ID: %s, Type: %s...\n", t.Id, t.Type)

	// 2. Simulate Work (e.g., video transcoding, report generation)
	workDuration := 3 * time.Second
	time.Sleep(workDuration)
	
	// Optional: Add some logic based on task type or payload if needed
	if t.GetType() == "VIDEO_TRANSCODE" {
		// In a real system, you would call an external library or API here
		// For now, we simulate success
		fmt.Printf("[Worker] Successfully transcoded video for Task ID: %s\n", t.Id)
	}

	// 3. Log Completion
	fmt.Printf("[Worker] Task ID: %s COMPLETED in %v\n", t.Id, workDuration)
	
	// Return nil for success, or a specific error if the job failed
	return nil
}