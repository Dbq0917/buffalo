package worker_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gobuffalo/buffalo/worker"
	"github.com/stretchr/testify/require"
)

// This external-package test exercises the public API exactly as an operator
// integration or a generated verification harness would use it.
func TestDurablePublicAPISmoke(t *testing.T) {
	dir := t.TempDir()
	var sent atomic.Int32

	w, err := worker.NewDurable(dir,
		worker.WithDurableConcurrency(2),
		worker.WithDurableMaxAttempts(3),
		worker.WithDurableRetryBackoff(time.Millisecond),
		worker.WithDurablePollInterval(2*time.Millisecond),
	)
	require.NoError(t, err)
	defer w.Close()

	require.NoError(t, w.Register("send-email", func(args worker.Args) error {
		_ = args["to"]
		sent.Add(1)
		return nil
	}))
	require.NoError(t, w.Start(context.Background()))

	batch := worker.Batch{
		ID:      "public-api-batch",
		Handler: "send-email",
		Items: []worker.Args{
			{"to": "one@example.com"},
			{"to": "two@example.com"},
			{"to": "three@example.com"},
		},
	}
	first, err := w.SubmitBatch(batch)
	require.NoError(t, err)
	require.True(t, first.Created)

	second, err := w.SubmitBatch(batch)
	require.NoError(t, err)
	require.False(t, second.Created, "identical batch ID is idempotent")

	require.Eventually(t, func() bool {
		return w.Stats().Succeeded == 3
	}, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(3), sent.Load())
	require.Equal(t, 0, w.Remaining())

	progress, err := w.BatchProgress("public-api-batch")
	require.NoError(t, err)
	require.Equal(t, worker.StatusSucceeded, progress.Status)
	require.Equal(t, 3, progress.Succeeded)

	server := httptest.NewServer(w.Handler())
	defer server.Close()

	resp, err := http.Get(server.URL + "/worker/stats")
	require.NoError(t, err)
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var stats worker.Stats
	require.NoError(t, json.Unmarshal(raw, &stats))
	require.Equal(t, 3, stats.Total)
	require.Equal(t, 3, stats.Succeeded)
	require.Equal(t, 0, stats.Remaining)
}
