// internal/http/handler.go
package handler

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"kafka/internal/contracts"
	"kafka/internal/kafka"
)

type APIHandler struct {
	producer *kafka.Producer
}

func NewAPIHandler(p *kafka.Producer) *APIHandler {
	return &APIHandler{producer: p}
}

type CreateOrderRequest struct {
	OrderID  string  `json:"order_id" binding:"required"`
	UserID   string  `json:"user_id" binding:"required"`
	Amount   float64 `json:"amount" binding:"required"`
	Currency string  `json:"currency" binding:"required"`
}

func (h *APIHandler) CreateOrder(c *gin.Context) {
	var req CreateOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	payload := contracts.OrderCreatedPayload{
		OrderID:  req.OrderID,
		UserID:   req.UserID,
		Amount:   req.Amount,
		Currency: req.Currency,
	}

	evt := contracts.Event{
		EventType: "order.created",
		Version:   1,
		Timestamp: time.Now().UTC(),
		Payload:   payload,
	}

	// key = OrderID -> all events for same order go to same partition
	if err := h.producer.Publish(contracts.TopicOrderCreatedAtoB, req.OrderID, evt); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to publish event"})
		return
	}

	// You can respond immediately (async processing)
	c.JSON(http.StatusAccepted, gin.H{"status": "accepted"})
}
