package main

import (
	"database/sql"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	_ "github.com/lib/pq"

	"github.com/IBM/sarama"
	"github.com/go-playground/validator"
	"github.com/polyakovaa/kafka/internal/models"
)

func main() {
	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true

	consumer, err := sarama.NewConsumer([]string{"kafka:9092"}, config)
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}
	defer consumer.Close()

	partConsumer, err := consumer.ConsumePartition("user_events", 0, sarama.OffsetNewest)

	if err != nil {
		log.Fatalf("Failed to consume partition: %v", err)
	}
	defer partConsumer.Close()
	log.Println("Consumer started, waiting for messages...")

	go func() {
		for err := range partConsumer.Errors() {
			log.Printf("Kafka error: %v", err)
		}
	}()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)

	var wg sync.WaitGroup
	workerCount := 3
	wg.Add(workerCount)

	for i := 0; i < workerCount; i++ {
		go worker(partConsumer.Messages(), &wg, i)
	}

	<-signals
	wg.Wait()

}
func worker(messages <-chan *sarama.ConsumerMessage, wg *sync.WaitGroup, workerID int) {
	defer wg.Done()

	connStr := "user=kafka_user password=testpass dbname=user_events host=postgres port=5432 sslmode=disable"
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		log.Printf("Worker %d: Error connecting to DB: %v", workerID, err)
		return
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		log.Printf("Worker %d: DB ping failed: %v", workerID, err)
		return
	}
	log.Printf("Worker %d: Connected to DB", workerID)

	validate := validator.New()

	for msg := range messages {
		log.Printf("Worker %d: Received message: %s", workerID, string(msg.Value))
		var event models.UserEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Println("Invalid JSON: ", err)
			continue
		}

		if err := validate.Struct(event); err != nil {
			log.Println("Invalid event: ", err)
			continue
		}

		eventTime, _ := time.Parse(time.RFC3339, event.Time)
		if event.Data == nil {
			event.Data = map[string]interface{}{}
		}

		jsonData, err := json.Marshal(event.Data)
		if err != nil {
			log.Printf("Worker %d: Failed to marshal data: %v", workerID, err)
			continue
		}

		result, err := db.Exec(
			"INSERT INTO user_events (user_id, type, data, time) VALUES ($1, $2, $3, $4)",
			event.UserID, event.Type, jsonData, eventTime,
		)
		if err != nil {
			log.Printf("Worker %d: DB insert error: %v", workerID, err)
			continue
		}

		rowsAffected, _ := result.RowsAffected()
		log.Printf("Worker %d: Inserted %d row(s)", workerID, rowsAffected)
	}
}
