// internal/kafka/consumer.go
package kafka

import (
	"context"
	"log"

	"github.com/IBM/sarama"
)

type MessageHandler func(ctx context.Context, msg *sarama.ConsumerMessage) error

type ConsumerGroupHandler struct {
	handler MessageHandler
}

func (h *ConsumerGroupHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *ConsumerGroupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (h *ConsumerGroupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		if err := h.handler(sess.Context(), msg); err != nil {
			log.Printf("message handle error: %v\n", err)
			// you may choose NOT to mark message if you want to retry or send to DLQ
		} else {
			sess.MarkMessage(msg, "")
		}
	}
	return nil
}

func StartConsumerGroup(ctx context.Context, brokers []string, groupID string, topics []string, handler MessageHandler) error {
	cfg := sarama.NewConfig()
	cfg.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRange
	cfg.Consumer.Offsets.Initial = sarama.OffsetNewest

	cg, err := sarama.NewConsumerGroup(brokers, groupID, cfg)
	if err != nil {
		return err
	}

	go func() {
		<-ctx.Done()
		if err := cg.Close(); err != nil {
			log.Printf("error closing consumer group: %v\n", err)
		}
	}()

	go func() {
		for {
			if err := cg.Consume(ctx, topics, &ConsumerGroupHandler{handler: handler}); err != nil {
				log.Printf("error from consumer: %v\n", err)
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()
	return nil
}
