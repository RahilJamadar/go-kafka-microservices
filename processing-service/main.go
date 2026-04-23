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

// IncomingEvent represents the raw message from Kafka
type IncomingEvent struct {
	EventID   string `json:"eventId"`
	UserID    int    `json:"userId"`
	Action    string `json:"action"`
	Timestamp string `json:"timestamp"`
	Location  string `json:"location"`
}

// UserInfo represents the data returned from the User Service
type UserInfo struct {
	UserID   int    `json:"userId"`
	Name     string `json:"name"`
	Email    string `json:"email"`
	Role     string `json:"role"`
	Location string `json:"location"`
}

type EnrichedEvent struct {
	EventID   string `json:"eventId"`
	Action    string `json:"action"`
	Timestamp string `json:"timestamp"`
	Location  string `json:"location"`
	User      struct {
		ID       string `json:"id"`
		Name     string `json:"name"`
		Email    string `json:"email"`
		Location string `json:"location"`
	} `json:"user"`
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
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			fmt.Printf("Error reading message: %v\n", err)
			break
		}

		var rawEvent IncomingEvent
		if err := json.Unmarshal(m.Value, &rawEvent); err != nil {
			fmt.Printf("Error unmarshaling: %v\n", err)
			continue
		}

		fmt.Printf("Received Event: %s from User: %d\n", rawEvent.Action, rawEvent.UserID)

		// 4. CALL USER SERVICE WITH RETRY LOGIC
		userData, err := fetchUserWithRetry(rawEvent.UserID)
		if err != nil {
			fmt.Printf("Failed to enrich event %s: %v\n", rawEvent.EventID, err)
			continue
		}

		// 5. Enrich data
		finalData := EnrichedEvent{
			EventID:   rawEvent.EventID,
			Action:    rawEvent.Action,
			Timestamp: rawEvent.Timestamp,
			Location:  rawEvent.Location,
		}

		finalData.User.ID = fmt.Sprintf("u%d", userData.UserID)
		finalData.User.Name = userData.Name
		finalData.User.Email = userData.Email
		finalData.User.Location = rawEvent.Location

		// 6. Push to enriched-events Kafka topic
		payload, _ := json.Marshal(finalData)
		err = writer.WriteMessages(context.Background(), kafka.Message{Value: payload})
		if err != nil {
			fmt.Printf("Error writing to Kafka: %v\n", err)
		} else {
			fmt.Println("Successfully enriched and sent to Kafka!")
		}
	}
}

func fetchUserWithRetry(userID int) (UserInfo, error) {
	var user UserInfo
	maxAttempts := 3
	initialDelay := 500 * time.Millisecond

	for i := 1; i <= maxAttempts; i++ {
		url := fmt.Sprintf("http://localhost:8081/users/%d", userID)
		resp, err := http.Get(url)

		if err == nil {
			defer resp.Body.Close()

			if resp.StatusCode == http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				json.Unmarshal(body, &user)
				return user, nil
			}

			// If it's a 4xx error (except maybe 429), don't retry (Permanent failure)
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				return user, fmt.Errorf("client error: %d", resp.StatusCode)
			}
		}

		// Exponential Back-off: 500ms -> 1s -> 2s
		if i < maxAttempts {
			delay := initialDelay * time.Duration(1<<(i-1))
			fmt.Printf("[Attempt %d] Service busy/down. Retrying in %v...\n", i, delay)
			time.Sleep(delay)
		} else {
			if err != nil {
				return user, err
			}
			return user, fmt.Errorf("failed after %d attempts", maxAttempts)
		}
	}

	return user, fmt.Errorf("unexpected error")
}
