package testutil

import (
	"context"
	"sync"

	"github.com/aegis/aegis/services/control-plane/internal/state"
)

type PublishedEvent struct {
	Topic     string
	Key       string
	Envelope  state.EventEnvelope
	Tombstone bool
}

type MockPublisher struct {
	mu     sync.Mutex
	events []PublishedEvent
	// Err, when set, fails every publish without recording it.
	Err error
}

func (p *MockPublisher) Publish(ctx context.Context, topic string, envelope state.EventEnvelope) error {
	return p.PublishKeyed(ctx, topic, envelope.WorkerID, envelope)
}

func (p *MockPublisher) PublishKeyed(_ context.Context, topic, key string, envelope state.EventEnvelope) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.Err != nil {
		return p.Err
	}
	p.events = append(p.events, PublishedEvent{Topic: topic, Key: key, Envelope: envelope})
	return nil
}

func (p *MockPublisher) PublishTombstone(_ context.Context, topic, key string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.Err != nil {
		return p.Err
	}
	p.events = append(p.events, PublishedEvent{Topic: topic, Key: key, Tombstone: true})
	return nil
}

func (p *MockPublisher) Events() []PublishedEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]PublishedEvent(nil), p.events...)
}
