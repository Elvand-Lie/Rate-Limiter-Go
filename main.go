package main

import (
	"bytes"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// PRODUCTION CONFIG
const N8N_URL = "http://localhost:5678/webhook-test/test"

func main() {
	r := gin.Default()

	// BUFFERED CHANNEL (The Queue)
	// Holds 5,000 requests in RAM.
	jobQueue := make(chan string, 5000)

	// RECEIVER (The Bouncer)
	// Accepts traffic instantly.
	r.POST("/webhook-shield", func(c *gin.Context) {
		body, _ := c.GetRawData()

		select {
		case jobQueue <- string(body):
			// 200 OK: "We got it (it's in the queue)"
			c.JSON(200, gin.H{"status": "queued", "depth": len(jobQueue)})
		default:
			// 503: "Back off, we are full"
			c.JSON(503, gin.H{"error": "queue full"})
		}
	})

	// WORKER (The Drip Feed)
	go func() {
		// COMPLEXITY RESTORED:
		// We define a strict client. If n8n takes >10s to reply, we cut it off.
		// This prevents "Zombie Connections" from eating your RAM.
		client := &http.Client{
			Timeout: 10 * time.Second,
		}

		for payload := range jobQueue {
			// 1. Log the work
			fmt.Printf("[Worker] Forwarding payload... | Queue Depth: %d\n", len(jobQueue))

			// 2. The "Real" Network Request
			// We create a new POST request with the payload
			req, _ := http.NewRequest("POST", N8N_URL, bytes.NewBufferString(payload))
			req.Header.Set("Content-Type", "application/json")

			// 3. Execute (and handle failure safely)
			resp, err := client.Do(req)
			if err != nil {
				fmt.Printf("Failed to reach n8n: %v\n", err)
			} else {
				resp.Body.Close() // Memory Leak Prevention: Always close bodies!
			}

			// 4. Rate Limit (The Shield)
			time.Sleep(200 * time.Millisecond)
		}
	}()

	fmt.Println("Limiter active on :8080")
	r.Run(":8080")
}
