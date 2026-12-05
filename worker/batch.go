package worker

import (
	"fmt"
	"strings"
	"time"
)

// Batch is one admin batch (for example a campaign of email recipients).
//
// ID is the idempotency key: submitting the same ID (the same batch clicked
// twice, or two processes handling the same form) coalesces into one batch and
// one set of jobs. Leave ID empty to generate a unique one. Items contains one
// Args payload per recipient/item; each item becomes one durable job.
type Batch struct {
	ID      string
	Handler string
	Items   []Args
}

// BatchResult is the outcome of SubmitBatch. Created is false when an existing
// batch with the same ID was reused (the duplicate click/process case).
type BatchResult struct {
	BatchID  string        `json:"batch_id"`
	Created  bool          `json:"created"`
	Progress BatchProgress `json:"progress"`
}

// SubmitBatch durably accepts a batch and enqueues one job per item. Concurrent
// submissions with the same Batch.ID are serialized by the store lock and
// coalesce: the batch and its recipient jobs are created exactly once.
func (w *Durable) SubmitBatch(batch Batch) (*BatchResult, error) {
	if _, err := w.runningContext(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(batch.Handler) == "" {
		return nil, fmt.Errorf("worker: batch handler cannot be empty")
	}
	if _, ok := w.handlerFor(batch.Handler); !ok {
		return nil, fmt.Errorf("no handler mapped for name %s", batch.Handler)
	}
	if batch.ID == "" {
		batch.ID = "batch-" + newJobID()
	}
	fingerprint := HashFingerprint(batch.Handler, batch.Items)
	now := time.Now()

	var result *BatchResult
	err := w.store.txn(func(st *replayState) error {
		if existing, ok := st.batches[batch.ID]; ok {
			if existing.Fingerprint != fingerprint {
				return ErrBatchConflict
			}
			// Reconcile items that may have been torn by a crash during an
			// earlier submission; deterministic job ids make this safe.
			for index, item := range batch.Items {
				jobID := batchJobID(batch.ID, index)
				if _, exists := st.jobs[jobID]; exists {
					continue
				}
				st.emitJob(newBatchJobRecord(batch, index, jobID, item, now))
			}
			existing.UpdatedAt = now
			st.emitBatch(existing)
			progress := batchProgressFrom(existing, st)
			result = &BatchResult{BatchID: batch.ID, Created: false, Progress: progress}
			return nil
		}

		record := &BatchRecord{
			ID:          batch.ID,
			Handler:     batch.Handler,
			Total:       len(batch.Items),
			Fingerprint: fingerprint,
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		st.emitBatch(record)
		for index, item := range batch.Items {
			jobID := batchJobID(batch.ID, index)
			st.emitJob(newBatchJobRecord(batch, index, jobID, item, now))
		}
		progress := batchProgressFrom(record, st)
		result = &BatchResult{BatchID: batch.ID, Created: true, Progress: progress}
		return nil
	})
	if err != nil {
		return nil, err
	}
	w.logger.Infof("batch %s accepted (handler=%s items=%d created=%v remaining=%d)",
		batch.ID, batch.Handler, len(batch.Items), result.Created, result.Progress.Remaining)
	w.signal()
	return result, nil
}

func newBatchJobRecord(batch Batch, index int, jobID string, item Args, now time.Time) *JobRecord {
	return &JobRecord{
		ID:      jobID,
		BatchID: batch.ID,
		Job: Job{
			Queue:   batch.ID,
			Handler: batch.Handler,
			Args:    item,
		},
		Status:    StatusPending,
		CreatedAt: now,
		UpdatedAt: now,
	}
}

// BatchProgress returns the current progress of one batch.
func (w *Durable) BatchProgress(batchID string) (BatchProgress, error) {
	return w.store.BatchProgress(batchID)
}

// ListBatches returns all batches ordered by ID with their current progress.
func (w *Durable) ListBatches() []BatchProgress {
	return w.store.ListBatchProgress()
}

// BatchProgress replays the log and returns the progress of one batch.
func (s *Store) BatchProgress(batchID string) (BatchProgress, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lockFile == nil {
		return BatchProgress{}, ErrWorkerStopped
	}
	if err := lockExclusive(s.lockFile.Fd()); err != nil {
		return BatchProgress{}, fmt.Errorf("worker: acquire queue lock: %w", err)
	}
	defer func() { _ = unlockExclusive(s.lockFile.Fd()) }()

	st, _, err := s.loadLocked()
	if err != nil {
		return BatchProgress{}, err
	}
	batch := st.batches[batchID]
	if batch == nil {
		return BatchProgress{}, ErrBatchNotFound
	}
	return batchProgressFrom(batch, st), nil
}

// ListBatchProgress replays the log and returns progress for every batch.
func (s *Store) ListBatchProgress() []BatchProgress {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lockFile == nil {
		return nil
	}
	if err := lockExclusive(s.lockFile.Fd()); err != nil {
		return nil
	}
	defer func() { _ = unlockExclusive(s.lockFile.Fd()) }()

	st, _, err := s.loadLocked()
	if err != nil {
		return nil
	}
	ids := make([]string, 0, len(st.batches))
	for id := range st.batches {
		ids = append(ids, id)
	}
	for i := 0; i < len(ids); i++ {
		for j := i + 1; j < len(ids); j++ {
			if ids[j] < ids[i] {
				ids[i], ids[j] = ids[j], ids[i]
			}
		}
	}
	progress := make([]BatchProgress, 0, len(ids))
	for _, id := range ids {
		progress = append(progress, batchProgressFrom(st.batches[id], st))
	}
	return progress
}
