package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/go-playground/validator"
	"github.com/polyakovaa/kafka/internal/models"
)

func main() {

	config := sarama.NewConfig()
	config.Producer.Return.Successes = true

	producer, err := sarama.NewAsyncProducer([]string{"kafka:9092"}, config)
	if err != nil {
		log.Fatalf("Failed to start producer: %v", err)
	}

	defer producer.Close()

	go func() {
		for {
			select {
			case err, ok := <-producer.Errors():
				if !ok {
					return
				}
				log.Printf("Failed to send message: %v", err)
			case success, ok := <-producer.Successes():
				if !ok {
					return
				}
				log.Printf("Message sent to partition %d at offset %d",
					success.Partition, success.Offset)
			}

		}
	}()

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigchan
		log.Println("Shutting down producer...")
		producer.AsyncClose()
		os.Exit(0)
	}()

	http.HandleFunc("/track", func(w http.ResponseWriter, r *http.Request) {
		trackHandler(w, r, producer)
	})

	server := &http.Server{
		Addr:         ":8080",
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	log.Println("Server producer started on port :8080")
	log.Fatal(server.ListenAndServe())
}

func trackHandler(w http.ResponseWriter, r *http.Request, producer sarama.AsyncProducer) {
	validate := validator.New()

	var event models.UserEvent
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	event.Time = time.Now().UTC().Format(time.RFC3339)

	if err := validate.Struct(event); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte("Invalid event: " + err.Error()))
		return
	}

	eventJSON, _ := json.Marshal(event)
	msg := &sarama.ProducerMessage{
		Topic:     "user_events",
		Key:       sarama.StringEncoder(event.UserID),
		Value:     sarama.StringEncoder(eventJSON),
		Timestamp: time.Now(),
	}

	select {
	case producer.Input() <- msg:
		w.WriteHeader(http.StatusOK)
	case <-time.After(5 * time.Second):
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte("Kafka producer overloaded"))
	}
}
