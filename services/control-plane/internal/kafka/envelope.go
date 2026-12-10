package kafka

import (
	"context"
	"time"

	"github.com/aegis/aegis/services/control-plane/internal/state"
)

const SchemaVersion = "aegis.events.v1"

type Publisher interface {
	// Publish keys the record by the envelope's worker ID.
	Publish(ctx context.Context, topic string, envelope state.EventEnvelope) error
	// PublishKeyed keys the record by key instead.
	PublishKeyed(ctx context.Context, topic, key string, envelope state.EventEnvelope) error
	// PublishTombstone writes a null value for key, so compaction drops the key.
	PublishTombstone(ctx context.Context, topic, key string) error
}

// FSMKey is the record key on topics that hold one record per FSM.
func FSMKey(workerID, errorType string) string {
	return workerID + ":" + errorType
}

func NewEnvelope(eventType string, incident state.Incident, producer string, causationID string, payload map[string]any, now time.Time) state.EventEnvelope {
	return state.EventEnvelope{
		EventID:       state.NewEventID(),
		EventType:     eventType,
		IncidentID:    incident.IncidentID,
		WorkerID:      incident.WorkerID,
		Producer:      producer,
		Timestamp:     now.UTC(),
		SchemaVersion: SchemaVersion,
		CorrelationID: incident.CorrelationID,
		CausationID:   causationID,
		Payload:       payload,
	}
}
