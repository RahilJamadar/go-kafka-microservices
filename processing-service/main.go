package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/segmentio/kafka-go"
)

// 1. Define the structures to match your diagram
type IncomingEvent struct {
	EventID   string `json:"eventId"`
	UserID    int    `json:"userId"`
	Action    string `json:"action"`
	Timestamp string `json:"timestamp"`
	Location  string `json:"location"`
}

type UserInfo struct {
	UserID int    `json:"userId"`
	Name   string `json:"name"`
	Email  string `json:"email"`
	Role   string `json:"role"`
}

type EnrichedEvent struct {
	IncomingEvent
	User UserInfo `json:"user"`
}

func main() {
	// 2. Setup Kafka Reader (Listening for raw events)
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "raw-events",
		GroupID: "processor-group",
	})

	// 3. Setup Kafka Writer (Sending enriched data)
	writer := &kafka.Writer{
		Addr:     kafka.TCP("localhost:9092"),
		Topic:    "enriched-events",
		Balancer: &kafka.LeastBytes{},
	}

	fmt.Println("Processing Service Started... Waiting for Kafka messages.")

	for {
		// Read message from Kafka
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			break
		}

		var event IncomingEvent
		json.Unmarshal(m.Value, &event)

		fmt.Printf("Received Event: %s from User: %d\n", event.Action, event.UserID)

		// 4. CALL USER SERVICE WITH 3 RETRIES
		userData, err := fetchUserWithRetry(event.UserID)
		if err != nil {
			fmt.Println("Failed to fetch user after 3 retries:", err)
			continue
		}

		// 5. Combine data
		finalData := EnrichedEvent{
			IncomingEvent: event,
			User:          userData,
		}

		// 6. Push to second Kafka topic
		payload, _ := json.Marshal(finalData)
		writer.WriteMessages(context.Background(), kafka.Message{Value: payload})
		fmt.Println("Successfully enriched and sent to Kafka!")
	}
}

func fetchUserWithRetry(userID int) (UserInfo, error) {
	var user UserInfo
	
	// Settings based on the article's recommendations
	maxAttempts := 3
	initialDelay := 500 * time.Millisecond // Start with 500ms
	
	for i := 1; i <= maxAttempts; i++ {
		url := fmt.Sprintf("http://localhost:8081/users/%d", userID)
		resp, err := http.Get(url)

		// 1. Check if the error is recoverable (e.g., network timeout or 5xx server error)
		// If it's a 404 (Not Found), the article suggests NOT retrying because it's a permanent fail.
		if err == nil {
			defer resp.Body.Close()
			
			if resp.StatusCode == http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				json.Unmarshal(body, &user)
				return user, nil
			}
			
			// If status is 4xx (Client Error), don't retry, just return the error.
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				return user, fmt.Errorf("permanent error: status %d", resp.StatusCode)
			}
		}

		// 2. Exponential Back-Off Logic
		if i < maxAttempts {
			// Calculation: delay doubles each time (500ms -> 1s -> 2s)
			delay := initialDelay * time.Duration(1<<(i-1)) 
			
			fmt.Printf("[Attempt %d] Temporary failure. Retrying in %v...\n", i, delay)
			time.Sleep(delay)
		} else {
			fmt.Printf("[Attempt %d] Final attempt failed.\n", i)
			if err != nil {
				return user, err
			}
			return user, fmt.Errorf("service unavailable after %d attempts", maxAttempts)
		}
	}
	
	return user, fmt.Errorf("unexpected retry exit")
}