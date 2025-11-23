// internal/contracts/events.go
package contracts

import "time"

type Event struct {
	EventType string      `json:"event_type"` // e.g. "order.created"
	Version   int         `json:"version"`    // for schema versioning
	Timestamp time.Time   `json:"timestamp"`
	Payload   interface{} `json:"payload"` // actual data
}
