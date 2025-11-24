package config

import "time"

const (
    // Max number of concurrent goroutines processing tasks
	MaxWorkerPoolSize = 5       // Set low for easy testing, increase to 50+ in production
    
    // Redis Connection Details
	RedisAddress      = "localhost:6379"
	PendingQueue      = "queue:pending"
	ProcessingQueue   = "queue:processing" // New queue for reliability
	ReaperTimeout = 5 * time.Minute
	ReaperInterval = 30 * time.Second
)