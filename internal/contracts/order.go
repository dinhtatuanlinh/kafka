// internal/contracts/order.go
package contracts

type OrderCreatedPayload struct {
	OrderID  string  `json:"order_id"`
	UserID   string  `json:"user_id"`
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency"`
}

type OrderStatusPayload struct {
	OrderID string `json:"order_id"`
	Status  string `json:"status"` // e.g. "CONFIRMED", "FAILED"
}
