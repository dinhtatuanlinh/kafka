// cmd/kafka/main.go
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"

	"kafka/internal/contracts"
	"kafka/internal/kafka"
)

func main() {
	brokers := []string{"localhost:9092"}
	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		log.Fatalf("failed to create producer: %v", err)
	}
	defer producer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start consumer to receive messages from B
	err = kafka.StartConsumerGroup(
		ctx,
		brokers,
		"kafka-group",
		[]string{contracts.TopicOrderStatusBtoA},
		handleOrderStatusFromB, // defined below
	)
	if err != nil {
		log.Fatalf("failed to start consumer group: %v", err)
	}

	router := gin.Default()
	api := NewAPIHandler(producer)

	router.POST("/orders", api.CreateOrder)

	srv := &http.Server{
		Addr:    ":8080",
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %s\n", err)
		}
	}()
	log.Println("Service A started on :8080")

	// graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	log.Println("Shutting down...")

	cancel()
	ctxTimeout, cancelTimeout := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelTimeout()
	if err := srv.Shutdown(ctxTimeout); err != nil {
		log.Fatalf("Server forced to shutdown: %v", err)
	}
}
