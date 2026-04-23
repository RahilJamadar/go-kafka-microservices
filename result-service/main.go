package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type EnrichedResult struct {
	EventID   string `json:"eventId" bson:"eventid"`
	UserID    string `json:"userId" bson:"userid"` 
	Action    string `json:"action" bson:"action"`
	Timestamp string `json:"timestamp" bson:"timestamp"`
	Location  string `json:"location" bson:"location"`
	User      struct {
		ID       string `json:"id" bson:"id"` 
		Name     string `json:"name" bson:"name"`
		Email    string `json:"email" bson:"email"`
		Location string `json:"location" bson:"location"` 
	} `json:"user" bson:"user"`
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI("mongodb://localhost:27017"))
	if err != nil {
		log.Fatal(err)
	}
	
	// Two separate collections
	passCollection := client.Database("result_db").Collection("pass_result")
	duplicateCollection := client.Database("result_db").Collection("duplicate")
	
	fmt.Println("Connected to MongoDB! Monitoring 'pass_result' and 'duplicate' tables.")

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "enriched-events",
		GroupID: "result-group",
	})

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

		// We search the 'pass_result' table for the same EventID
		filter := bson.M{"eventid": result.EventID}
		var existing EnrichedResult
		
		err = passCollection.FindOne(context.Background(), filter).Decode(&existing)

		if err == mongo.ErrNoDocuments {
			// CASE: PASS RESULT (First time seeing this event)
			_, insertErr := passCollection.InsertOne(context.Background(), result)
			if insertErr != nil {
				log.Printf("Error saving to Pass Result: %v", insertErr)
			} else {
				fmt.Printf("✅ [PASS] Event %s saved to main table.\n", result.EventID)
			}
		} else {
			// CASE: DUPLICATE (EventID already exists)
			_, insertErr := duplicateCollection.InsertOne(context.Background(), result)
			if insertErr != nil {
				log.Printf("Error saving to Duplicate: %v", insertErr)
			} else {
				fmt.Printf("[DUPLICATE] Event %s moved to duplicate table.\n", result.EventID)
			}
		}
	}
}