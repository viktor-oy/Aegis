package delivery

import (
	"context"
	"errors"
	"fmt"
	"github.com/aegis/aegis/services/sink/internal/types"
	"sync"
	"time"
)

const (
	TopicGenerated = "aegis.report.generated"
	TopicStatus    = "aegis.report.delivery.status"
	TopicRetry     = "aegis.report.delivery.retry"
	TopicDLQ       = "aegis.report.delivery.dlq"
)

type Sink interface {
	Name() string
	Deliver(ctx context.Context, report types.IncidentReport) (string, error)
}

type StatusPublisher interface {
	PublishStatus(ctx context.Context, topic string, result types.Result) error
}

type Worker struct {
	sinks       []Sink
	publisher   StatusPublisher
	maxAttempts int
	seen        map[string]bool
	mu          sync.Mutex
}

func NewWorker(sinks []Sink, publisher StatusPublisher, maxAttempts int) *Worker {
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	return &Worker{
		sinks:       sinks,
		publisher:   publisher,
		maxAttempts: maxAttempts,
		seen:        map[string]bool{},
	}
}

func (w *Worker) Deliver(ctx context.Context, report types.IncidentReport) ([]types.Result, error) {
	if report.IncidentID == "" || report.WorkerID == "" {
		return nil, errors.New("incident report requires incident_id and worker_id")
	}
	w.mu.Lock()
	if w.seen[report.IncidentID] {
		w.mu.Unlock()
		return []types.Result{{
			IncidentID:    report.IncidentID,
			Status:        "duplicate_skipped",
			CorrelationID: report.CorrelationID,
			CompletedAt:   time.Now().UTC(),
		}}, nil
	}
	w.seen[report.IncidentID] = true
	w.mu.Unlock()

	results := make([]types.Result, 0, len(w.sinks))
	anySuccess := false
	var lastErr error
	for _, sink := range w.sinks {
		result := w.deliverOne(ctx, sink, report)
		results = append(results, result)
		if result.Status == "delivered" {
			anySuccess = true
		} else {
			lastErr = errors.New(result.Error)
		}
	}

	aggResult := types.Result{
		IncidentID:    report.IncidentID,
		Sink:          "aggregated",
		CorrelationID: report.CorrelationID,
		CompletedAt:   time.Now().UTC(),
		Attempts:      1,
	}

	topic := TopicStatus
	if anySuccess {
		aggResult.Status = "delivered"
	} else {
		aggResult.Status = "dlq"
		topic = TopicDLQ
		if lastErr != nil {
			aggResult.Error = lastErr.Error()
		}
	}

	if err := w.publisher.PublishStatus(ctx, topic, aggResult); err != nil {
		return results, fmt.Errorf("publish delivery status: %w", err)
	}

	return results, nil
}

func (w *Worker) deliverOne(ctx context.Context, sink Sink, report types.IncidentReport) types.Result {
	result := types.Result{
		IncidentID:    report.IncidentID,
		Sink:          sink.Name(),
		CorrelationID: report.CorrelationID,
		CompletedAt:   time.Now().UTC(),
	}
	var lastErr error
	for attempt := 1; attempt <= w.maxAttempts; attempt++ {
		archiveRef, err := sink.Deliver(ctx, report)
		result.Attempts = attempt
		if err == nil {
			result.Status = "delivered"
			result.ArchiveRef = archiveRef
			return result
		}
		lastErr = err
	}
	result.Status = "dlq"
	result.Error = lastErr.Error()
	return result
}

type MemoryStatusPublisher struct {
	mu      sync.Mutex
	Records []PublishedStatus
}

type PublishedStatus struct {
	Topic  string
	Result types.Result
}

func (p *MemoryStatusPublisher) PublishStatus(_ context.Context, topic string, result types.Result) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Records = append(p.Records, PublishedStatus{Topic: topic, Result: result})
	return nil
}
