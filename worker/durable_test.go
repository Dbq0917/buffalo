package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func durableWaitUntil(t *testing.T, timeout time.Duration, condition func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, message)
}

func newDurableTestWorker(t *testing.T, dir string, opts ...DurableOption) *Durable {
	t.Helper()
	defaults := []DurableOption{
		WithDurablePollInterval(5 * time.Millisecond),
		WithDurableRetryBackoff(2 * time.Millisecond),
		WithDurableCompactThreshold(0),
	}
	w, err := NewDurable(dir, append(defaults, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func startDurableTestWorker(t *testing.T, w *Durable) {
	t.Helper()
	require.NoError(t, w.Start(context.Background()))
}

func durableCountingHandler(calls *atomic.Int32, delay time.Duration) Handler {
	return func(Args) error {
		calls.Add(1)
		if delay > 0 {
			time.Sleep(delay)
		}
		return nil
	}
}

func TestDurable_ImplementsWorkerInterface(t *testing.T) {
	var _ Worker = (*Durable)(nil)
	var _ Worker = (*FileWorker)(nil)
}

func TestDurable_PerformRunsAndSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	var calls atomic.Int32

	w := newDurableTestWorker(t, dir)
	require.NoError(t, w.Register("ok", durableCountingHandler(&calls, 0)))
	startDurableTestWorker(t, w)

	require.NoError(t, w.Perform(Job{Handler: "ok", Args: Args{"recipients": 1}}))
	durableWaitUntil(t, 3*time.Second, func() bool { return w.Stats().Succeeded == 1 }, "job executed")
	require.Equal(t, int32(1), calls.Load())
	require.NoError(t, w.Close())

	reopened, err := NewDurable(dir,
		WithDurablePollInterval(5*time.Millisecond),
		WithDurableCompactThreshold(0))
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	snapshot, err := reopened.Snapshot()
	require.NoError(t, err)
	require.Equal(t, 1, snapshot.Stats.Total)
	require.Equal(t, 1, snapshot.Stats.Succeeded)
	require.Equal(t, 0, snapshot.Stats.Remaining)
	require.Equal(t, StatusSucceeded, snapshot.Jobs[0].Status)
}

func TestDurable_PerformValidationAndLifecycle(t *testing.T) {
	dir := t.TempDir()
	w := newDurableTestWorker(t, dir)

	err := w.Perform(Job{Handler: "sample"})
	require.ErrorIs(t, err, ErrNotStarted)

	startDurableTestWorker(t, w)

	require.Error(t, w.Perform(Job{}))
	require.Error(t, w.Perform(Job{Handler: "unknown-handler"}))
	require.NoError(t, w.Register("sample", sampleHandler))
	require.Error(t, w.Register("sample", sampleHandler))

	require.NoError(t, w.Perform(Job{Handler: "sample"}))
	durableWaitUntil(t, 3*time.Second, func() bool { return w.Stats().Succeeded == 1 }, "registered job ran")

	require.NoError(t, w.Stop())
	err = w.Perform(Job{Handler: "sample"})
	require.Error(t, err)
}

func TestDurable_RestartContinuesPendingBatch(t *testing.T) {
	dir := t.TempDir()
	var calls atomic.Int32
	handler := durableCountingHandler(&calls, 80*time.Millisecond)
	items := []Args{{"to": "a@example.com"}, {"to": "b@example.com"}, {"to": "c@example.com"}}

	first := newDurableTestWorker(t, dir, WithDurableConcurrency(1))
	require.NoError(t, first.Register("send-email", handler))
	startDurableTestWorker(t, first)

	result, err := first.SubmitBatch(Batch{ID: "restart-batch", Handler: "send-email", Items: items})
	require.NoError(t, err)
	require.True(t, result.Created)

	durableWaitUntil(t, 2*time.Second, func() bool {
		stats := first.Stats()
		return stats.Running+stats.Succeeded >= 1
	}, "first job claimed before restart")

	require.NoError(t, first.Close())

	second := newDurableTestWorker(t, dir, WithDurableConcurrency(2))
	require.NoError(t, second.Register("send-email", handler))
	startDurableTestWorker(t, second)

	durableWaitUntil(t, 8*time.Second, func() bool { return second.Stats().Succeeded == 3 }, "all batch jobs finish after restart")
	require.Equal(t, int32(3), calls.Load(), "every recipient job executes exactly once across the restart")

	progress, err := second.BatchProgress("restart-batch")
	require.NoError(t, err)
	require.Equal(t, 3, progress.JobCount)
	require.Equal(t, 3, progress.Succeeded)
	require.Equal(t, 0, progress.Remaining)
	require.Equal(t, StatusSucceeded, progress.Status)
}

func TestDurable_CorruptLinesAreIsolatedAndQueueKeepsWorking(t *testing.T) {
	dir := t.TempDir()
	var calls atomic.Int32

	first := newDurableTestWorker(t, dir)
	require.NoError(t, first.Register("send-email", durableCountingHandler(&calls, 0)))
	startDurableTestWorker(t, first)

	_, err := first.SubmitBatch(Batch{
		ID:      "good-batch",
		Handler: "send-email",
		Items:   []Args{{"to": "a@example.com"}, {"to": "b@example.com"}},
	})
	require.NoError(t, err)
	durableWaitUntil(t, 3*time.Second, func() bool { return first.Stats().Succeeded == 2 }, "valid batch processed")
	require.NoError(t, first.Close())

	logPath := filepath.Join(dir, queueFileName)
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	require.NoError(t, err)
	_, err = logFile.WriteString(`{"seq":9001,"kind":"job","job":{"id":"half-written` + "\n")
	require.NoError(t, err)
	_, err = logFile.WriteString("this line is not json at all\n")
	require.NoError(t, err)
	_, err = logFile.WriteString(`{"seq":9002,"kind":"job"}` + "\n")
	require.NoError(t, err)
	// A torn final write with no trailing newline (process killed mid-write).
	_, err = logFile.WriteString(`{"seq":9003,"kind":"job","job":{"id":"torn-at-eof`)
	require.NoError(t, err)
	require.NoError(t, logFile.Close())

	reopened := newDurableTestWorker(t, dir)
	snapshot, err := reopened.Snapshot()
	require.NoError(t, err)
	require.Equal(t, 4, snapshot.Stats.CorruptLines, "every bad line including the torn EOF line is counted")
	require.Equal(t, 2, snapshot.Stats.Total, "valid jobs from before the bad lines are still loaded")
	require.Equal(t, 2, snapshot.Stats.Succeeded)

	quarantine, err := os.ReadFile(filepath.Join(dir, corruptFileName))
	require.NoError(t, err)
	require.Contains(t, string(quarantine), "not json at all")
	require.Contains(t, string(quarantine), "torn-at-eof")

	require.NoError(t, reopened.Register("send-email", durableCountingHandler(&calls, 0)))
	startDurableTestWorker(t, reopened)
	_, err = reopened.SubmitBatch(Batch{
		ID:      "after-corruption",
		Handler: "send-email",
		Items:   []Args{{"to": "c@example.com"}},
	})
	require.NoError(t, err)
	durableWaitUntil(t, 3*time.Second, func() bool { return reopened.Stats().Succeeded == 3 }, "queue still processes new jobs after corruption")
	require.Equal(t, int32(3), calls.Load())
}

func TestDurable_RetryTransientHandlerError(t *testing.T) {
	dir := t.TempDir()
	var attempts atomic.Int32

	w := newDurableTestWorker(t, dir,
		WithDurableMaxAttempts(5),
		WithDurableRetryBackoff(2*time.Millisecond))
	require.NoError(t, w.Register("flaky", func(Args) error {
		if attempts.Add(1) < 3 {
			return errors.New("smtp temporary failure")
		}
		return nil
	}))
	startDurableTestWorker(t, w)

	require.NoError(t, w.Perform(Job{Handler: "flaky", Args: Args{"to": "flaky@example.com"}}))
	durableWaitUntil(t, 5*time.Second, func() bool { return w.Stats().Succeeded == 1 }, "flaky job retried to success")
	require.Equal(t, int32(3), attempts.Load())
	require.Equal(t, 0, w.Stats().Dead)
}

func TestDurable_DeadJobCanBeRetriedManually(t *testing.T) {
	dir := t.TempDir()
	var calls atomic.Int32
	var succeed atomic.Bool

	w := newDurableTestWorker(t, dir,
		WithDurableMaxAttempts(2),
		WithDurableRetryBackoff(time.Millisecond))
	require.NoError(t, w.Register("conditional", func(Args) error {
		calls.Add(1)
		if succeed.Load() {
			return nil
		}
		return errors.New("handler keeps failing")
	}))
	startDurableTestWorker(t, w)

	_, err := w.SubmitBatch(Batch{ID: "dead-retry-batch", Handler: "conditional", Items: []Args{{"to": "x@example.com"}}})
	require.NoError(t, err)
	durableWaitUntil(t, 5*time.Second, func() bool { return w.Stats().Dead == 1 }, "job exhausts attempts and becomes dead")
	require.Equal(t, int32(2), calls.Load())

	succeed.Store(true)
	retried, err := w.RetryBatch("dead-retry-batch")
	require.NoError(t, err)
	require.Equal(t, 1, retried)
	durableWaitUntil(t, 5*time.Second, func() bool { return w.Stats().Succeeded == 1 }, "manual retry succeeds")
	require.Equal(t, int32(3), calls.Load())

	count, err := w.RetryFailed()
	require.NoError(t, err)
	require.Equal(t, 0, count)
}

func TestDurable_DuplicateBatchSubmissionCoalescesAcrossInstances(t *testing.T) {
	dir := t.TempDir()
	var calls atomic.Int32
	handler := durableCountingHandler(&calls, 20*time.Millisecond)

	first := newDurableTestWorker(t, dir, WithDurableConcurrency(2))
	second := newDurableTestWorker(t, dir, WithDurableConcurrency(2))
	require.NoError(t, first.Register("send-email", handler))
	require.NoError(t, second.Register("send-email", handler))
	startDurableTestWorker(t, first)
	startDurableTestWorker(t, second)

	const recipientCount = 8
	items := make([]Args, recipientCount)
	for i := range items {
		items[i] = Args{"to": fmt.Sprintf("user-%d@example.com", i)}
	}
	spec := Batch{ID: "same-batch", Handler: "send-email", Items: items}

	var wg sync.WaitGroup
	results := make([]*BatchResult, 2)
	callErrs := make([]error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		results[0], callErrs[0] = first.SubmitBatch(spec)
	}()
	go func() {
		defer wg.Done()
		results[1], callErrs[1] = second.SubmitBatch(spec)
	}()
	wg.Wait()
	require.NoError(t, callErrs[0])
	require.NoError(t, callErrs[1])

	createdCount := 0
	for _, result := range results {
		if result.Created {
			createdCount++
		}
	}
	require.Equal(t, 1, createdCount, "exactly one submission creates the batch; the duplicate coalesces")

	durableWaitUntil(t, 10*time.Second, func() bool { return first.Stats().Succeeded == recipientCount }, "all recipients sent once")
	require.Equal(t, int32(recipientCount), calls.Load(), "no recipient receives twice")

	progress, err := second.BatchProgress("same-batch")
	require.NoError(t, err)
	require.Equal(t, recipientCount, progress.Succeeded)
	require.Equal(t, 0, progress.Remaining)
}

func TestDurable_ProgressVisibleAndHTTPEndpoints(t *testing.T) {
	dir := t.TempDir()
	release := make(chan struct{})
	var started atomic.Int32

	w := newDurableTestWorker(t, dir, WithDurableConcurrency(1))
	require.NoError(t, w.Register("slow-send", func(Args) error {
		started.Add(1)
		<-release
		return nil
	}))
	startDurableTestWorker(t, w)

	items := []Args{{"i": 0}, {"i": 1}, {"i": 2}, {"i": 3}, {"i": 4}}
	result, err := w.SubmitBatch(Batch{ID: "progress-batch", Handler: "slow-send", Items: items})
	require.NoError(t, err)
	require.Equal(t, 5, result.Progress.Total)

	durableWaitUntil(t, 2*time.Second, func() bool { return w.Stats().Running == 1 }, "one job is running")

	stats := w.Stats()
	require.Equal(t, 5, stats.Total)
	require.Equal(t, 1, stats.Running)
	require.Equal(t, 5, stats.Remaining, "remaining counts unfinished (including the running job)")

	progress, err := w.BatchProgress("progress-batch")
	require.NoError(t, err)
	require.Equal(t, 5, progress.JobCount)
	require.Equal(t, 1, progress.Running)
	require.Equal(t, 5, progress.Remaining)
	require.Equal(t, StatusRunning, progress.Status)
	require.Equal(t, int32(1), started.Load())

	server := httptest.NewServer(w.Handler())
	defer server.Close()

	resp, err := http.Get(server.URL + "/worker/stats")
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var statsJSON Stats
	require.NoError(t, json.Unmarshal(body, &statsJSON))
	require.Equal(t, 5, statsJSON.Remaining)
	require.Equal(t, 1, statsJSON.Running)

	resp, err = http.Get(server.URL + "/worker/batches/progress-batch")
	require.NoError(t, err)
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var progressJSON BatchProgress
	require.NoError(t, json.Unmarshal(body, &progressJSON))
	require.Equal(t, "progress-batch", progressJSON.ID)

	resp, err = http.Get(server.URL + "/worker/batches/missing-batch")
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	resp, err = http.Get(server.URL + "/worker/")
	require.NoError(t, err)
	dashboard, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, string(dashboard), "还剩多少")
	require.Contains(t, string(dashboard), "批量发信")

	postBody := `{"id":"http-batch","handler":"slow-send","items":[{"to":"http@example.com"}]}`
	resp, err = http.Post(server.URL+"/worker/batches", "application/json", strings.NewReader(postBody))
	require.NoError(t, err)
	postResponse, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusCreated, resp.StatusCode, string(postResponse))

	resp, err = http.Post(server.URL+"/worker/batches/progress-batch/retry", "", nil)
	require.NoError(t, err)
	retryBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, string(retryBody), `"retried":0`)

	close(release)
	durableWaitUntil(t, 5*time.Second, func() bool { return w.Stats().Succeeded == 6 }, "all jobs including HTTP-submitted batch finish")
	require.Equal(t, int32(6), started.Load())
}

func TestDurable_PerformInIsPersistedAndRuns(t *testing.T) {
	dir := t.TempDir()
	var hits atomic.Int32

	w := newDurableTestWorker(t, dir)
	require.NoError(t, w.Register("later", durableCountingHandler(&hits, 0)))
	startDurableTestWorker(t, w)

	require.NoError(t, w.PerformIn(Job{Handler: "later"}, 200*time.Millisecond))
	time.Sleep(60 * time.Millisecond)
	require.Equal(t, int32(0), hits.Load(), "scheduled job must not run before its time")
	durableWaitUntil(t, 3*time.Second, func() bool { return hits.Load() == 1 }, "scheduled job runs after delay")
}

func TestDurable_CompactionRewritesValidLinesAndKeepsState(t *testing.T) {
	dir := t.TempDir()
	var calls atomic.Int32

	w := newDurableTestWorker(t, dir, WithDurableCompactThreshold(5))
	require.NoError(t, w.Register("noop", durableCountingHandler(&calls, 0)))
	startDurableTestWorker(t, w)

	for batchIndex := 0; batchIndex < 3; batchIndex++ {
		items := []Args{{"i": 0}, {"i": 1}, {"i": 2}}
		_, err := w.SubmitBatch(Batch{
			ID:      fmt.Sprintf("compact-batch-%d", batchIndex),
			Handler: "noop",
			Items:   items,
		})
		require.NoError(t, err)
	}
	durableWaitUntil(t, 5*time.Second, func() bool { return w.Stats().Succeeded == 9 }, "all compacted batches finish")
	require.NoError(t, w.Close())

	logData, err := os.ReadFile(filepath.Join(dir, queueFileName))
	require.NoError(t, err)
	require.True(t, bytes.HasSuffix(logData, []byte("\n")), "rewritten log ends with a newline")
	for _, line := range strings.Split(strings.TrimSpace(string(logData)), "\n") {
		var rec queueRecord
		require.NoError(t, json.Unmarshal([]byte(line), &rec), "every compacted line is valid JSON")
	}

	reopened := newDurableTestWorker(t, dir, WithDurableCompactThreshold(5))
	snapshot, err := reopened.Snapshot()
	require.NoError(t, err)
	require.Equal(t, 9, snapshot.Stats.Total)
	require.Equal(t, 9, snapshot.Stats.Succeeded)
	require.Len(t, snapshot.Batches, 3)

	require.NoError(t, reopened.Register("noop", durableCountingHandler(&calls, 0)))
	startDurableTestWorker(t, reopened)
	_, err = reopened.SubmitBatch(Batch{ID: "post-compact-batch", Handler: "noop", Items: []Args{{"i": 0}}})
	require.NoError(t, err)
	durableWaitUntil(t, 5*time.Second, func() bool { return reopened.Stats().Succeeded == 10 }, "append after compaction works")
}

func TestDurable_BatchIDConflictRejected(t *testing.T) {
	dir := t.TempDir()
	w := newDurableTestWorker(t, dir)
	require.NoError(t, w.Register("mail", durableCountingHandler(new(atomic.Int32), 0)))
	startDurableTestWorker(t, w)

	_, err := w.SubmitBatch(Batch{ID: "conflict", Handler: "mail", Items: []Args{{"to": "a@x"}}})
	require.NoError(t, err)
	_, err = w.SubmitBatch(Batch{ID: "conflict", Handler: "mail", Items: []Args{{"to": "different@x"}}})
	require.ErrorIs(t, err, ErrBatchConflict)
}

func TestDurable_HandlerPanicIsCaughtAndRetried(t *testing.T) {
	dir := t.TempDir()
	var calls atomic.Int32

	w := newDurableTestWorker(t, dir,
		WithDurableMaxAttempts(4),
		WithDurableRetryBackoff(2*time.Millisecond))
	require.NoError(t, w.Register("panicky", func(Args) error {
		if calls.Add(1) == 1 {
			panic("boom: nil pointer on first send")
		}
		return nil
	}))
	startDurableTestWorker(t, w)

	require.NoError(t, w.Perform(Job{Handler: "panicky"}))
	durableWaitUntil(t, 5*time.Second, func() bool { return w.Stats().Succeeded == 1 }, "panic is recovered and the job is retried")
	require.Equal(t, int32(2), calls.Load())
	require.Equal(t, 0, w.Stats().Dead)
}
