package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// The structure exactly matches the "enriched" output from the Processing Service
type EnrichedResult struct {
	EventID   string `json:"eventId"`
	UserID    int    `json:"userId"`
	Action    string `json:"action"`
	Timestamp string `json:"timestamp"`
	Location  string `json:"location"`
	User      struct {
		Name  string `json:"name"`
		Email string `json:"email"`
		Role  string `json:"role"`
	} `json:"user"`
}

func main() {
	// 1. Setup MongoDB Connection
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI("mongodb://localhost:27017"))
	if err != nil {
		log.Fatal(err)
	}
	collection := client.Database("result_db").Collection("events")
	fmt.Println("Connected to MongoDB!")

	// 2. Setup Kafka Reader
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "enriched-events",
		GroupID: "result-group",
	})

	fmt.Println("Result Service Started... Waiting for enriched messages.")

	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("error reading message: %v", err)
			break
		}

		var result EnrichedResult
		if err := json.Unmarshal(m.Value, &result); err != nil {
			log.Printf("error unmarshaling: %v", err)
			continue
		}

		// 3. Save to MongoDB
		_, insertErr := collection.InsertOne(context.Background(), result)
		if insertErr != nil {
			log.Printf("error saving to DB: %v", insertErr)
		} else {
			fmt.Printf("Successfully saved event %s for user %s to database!\n", result.EventID, result.User.Name)
		}
	}
}