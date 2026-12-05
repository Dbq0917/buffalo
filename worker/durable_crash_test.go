package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestDurableHelperProcess is the entry point used when the test binary is
// re-executed as an independent OS process. The DURABLE_HELPER_MODE env var
// selects the scenario; under a normal `go test` run it does nothing.
func TestDurableHelperProcess(t *testing.T) {
	switch os.Getenv("DURABLE_HELPER_MODE") {
	case "crash":
		helperRunCrash()
	case "resume":
		helperRunResume()
	case "submit":
		helperRunSubmit()
	case "":
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown DURABLE_HELPER_MODE %q\n", os.Getenv("DURABLE_HELPER_MODE"))
		os.Exit(2)
	}
}

func helperEnv() (dir, batchID string, size int) {
	dir = os.Getenv("DURABLE_STORE_DIR")
	batchID = os.Getenv("DURABLE_BATCH_ID")
	size, _ = strconv.Atoi(os.Getenv("DURABLE_BATCH_SIZE"))
	return
}

func helperItems(batchID string, size int) []Args {
	items := make([]Args, size)
	for i := range items {
		items[i] = Args{"job": fmt.Sprintf("%s-item-%06d", batchID, i)}
	}
	return items
}

// helperRunCrash starts a worker, submits a batch, lets the first handler mark
// itself started and then blocks forever so the parent can SIGKILL the process
// mid-run.
func helperRunCrash() {
	dir, batchID, size := helperEnv()
	w, err := NewDurable(dir,
		WithDurableConcurrency(1),
		WithDurablePollInterval(2*time.Millisecond),
		WithDurableCompactThreshold(0))
	if err != nil {
		fmt.Println("crash helper: NewDurable:", err)
		os.Exit(1)
	}
	if err := w.Register("send", func(args Args) error {
		jobID, _ := args["job"].(string)
		_ = os.WriteFile(filepath.Join(dir, "started-"+jobID), []byte("1"), 0o644)
		time.Sleep(60 * time.Second)
		return nil
	}); err != nil {
		os.Exit(1)
	}
	if err := w.Start(context.Background()); err != nil {
		os.Exit(1)
	}
	if _, err := w.SubmitBatch(Batch{ID: batchID, Handler: "send", Items: helperItems(batchID, size)}); err != nil {
		fmt.Println("crash helper: submit:", err)
		os.Exit(1)
	}
	marker := filepath.Join(dir, "started-"+fmt.Sprintf("%s-item-%06d", batchID, 0))
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(30 * time.Second)
	os.Exit(0)
}

// helperRunResume opens the same store after the crash, registers a counting
// handler, and waits until every job is done.
func helperRunResume() {
	dir, _, size := helperEnv()
	invocationPath := filepath.Join(dir, "invocations.log")
	w, err := NewDurable(dir,
		WithDurableConcurrency(2),
		WithDurablePollInterval(2*time.Millisecond),
		WithDurableRetryBackoff(time.Millisecond),
		WithDurableCompactThreshold(0))
	if err != nil {
		fmt.Println("resume helper: NewDurable:", err)
		os.Exit(1)
	}
	if err := w.Register("send", func(args Args) error {
		jobID, _ := args["job"].(string)
		if file, openErr := os.OpenFile(invocationPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); openErr == nil {
			_, _ = fmt.Fprintln(file, jobID)
			_ = file.Close()
		}
		time.Sleep(20 * time.Millisecond)
		return nil
	}); err != nil {
		os.Exit(1)
	}
	if err := w.Start(context.Background()); err != nil {
		os.Exit(1)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		stats := w.Stats()
		if stats.Succeeded >= size && stats.Remaining == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	result, _ := json.Marshal(map[string]any{"stats": w.Stats()})
	fmt.Println("RESUME_RESULT " + string(result))
	os.Exit(0)
}

// helperRunSubmit is one of two independent processes submitting and running
// the same batch against one shared directory.
func helperRunSubmit() {
	dir, batchID, size := helperEnv()
	tag := os.Getenv("DURABLE_PROCESS_TAG")
	invocationPath := filepath.Join(dir, "invocations-cross.log")
	w, err := NewDurable(dir,
		WithDurableConcurrency(2),
		WithDurablePollInterval(2*time.Millisecond),
		WithDurableRetryBackoff(time.Millisecond),
		WithDurableCompactThreshold(0))
	if err != nil {
		fmt.Println("submit helper: NewDurable:", err)
		os.Exit(1)
	}
	if err := w.Register("send", func(args Args) error {
		jobID, _ := args["job"].(string)
		if file, openErr := os.OpenFile(invocationPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); openErr == nil {
			_, _ = fmt.Fprintf(file, "%s %s\n", tag, jobID)
			_ = file.Close()
		}
		time.Sleep(80 * time.Millisecond)
		return nil
	}); err != nil {
		os.Exit(1)
	}
	if err := w.Start(context.Background()); err != nil {
		os.Exit(1)
	}
	result, err := w.SubmitBatch(Batch{ID: batchID, Handler: "send", Items: helperItems(batchID, size)})
	if err != nil {
		fmt.Println("submit helper:", err)
		os.Exit(1)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		stats := w.Stats()
		if stats.Succeeded >= size && stats.Remaining == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	payload, _ := json.Marshal(map[string]any{
		"tag":     tag,
		"created": result.Created,
		"stats":   w.Stats(),
	})
	fmt.Println("SUBMIT_RESULT " + string(payload))
	os.Exit(0)
}

func helperTestBinary(t *testing.T) string {
	t.Helper()
	binary, err := os.Executable()
	require.NoError(t, err)
	return binary
}

func runHelperProcess(t *testing.T, binary string, mode string, dir string, batchID string, size int, extraEnv ...string) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	cmd := exec.Command(binary, "-test.run=^TestDurableHelperProcess$", "-test.count=1")
	output := &bytes.Buffer{}
	cmd.Stdout = output
	cmd.Stderr = output
	env := append(os.Environ(),
		"DURABLE_HELPER_MODE="+mode,
		"DURABLE_STORE_DIR="+dir,
		"DURABLE_BATCH_ID="+batchID,
		"DURABLE_BATCH_SIZE="+strconv.Itoa(size),
	)
	cmd.Env = append(env, extraEnv...)
	require.NoError(t, cmd.Start())
	return cmd, output
}

func parsePrefixedJSON(t *testing.T, output []byte, prefix string) map[string]any {
	t.Helper()
	for _, line := range strings.Split(string(output), "\n") {
		if strings.HasPrefix(line, prefix) {
			var payload map[string]any
			require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(line, prefix)), &payload))
			return payload
		}
	}
	t.Fatalf("prefix %q not found in output:\n%s", prefix, output)
	return nil
}

// TestDurable_ProcessKilledMidRun_ResumesAfterRestart proves crash recovery
// across real OS processes: SIGKILL the worker while the first job is running,
// then start a fresh process on the same directory and assert every job
// completes and the killed job is redone exactly once by the resumer.
func TestDurable_ProcessKilledMidRun_ResumesAfterRestart(t *testing.T) {
	dir := t.TempDir()
	binary := helperTestBinary(t)
	const batchSize = 5

	crashCmd, crashOutput := runHelperProcess(t, binary, "crash", dir, "crash-batch", batchSize)
	t.Cleanup(func() {
		_ = crashCmd.Process.Kill()
		_ = crashCmd.Wait()
	})
	marker := filepath.Join(dir, "started-crash-batch-item-000000")
	durableWaitUntil(t, 15*time.Second, func() bool {
		_, err := os.Stat(marker)
		return err == nil
	}, "crash helper signals the first running job")

	require.NoError(t, crashCmd.Process.Kill())
	_ = crashCmd.Wait()
	// The killed helper may have emitted logger lines into crashOutput; the
	// marker file above already proves its first handler was running.
	_ = crashOutput

	resumeCmd, resumeOutput := runHelperProcess(t, binary, "resume", dir, "crash-batch", batchSize)
	require.NoError(t, resumeCmd.Wait(), "resume helper should succeed:\n%s", resumeOutput.String())

	result := parsePrefixedJSON(t, resumeOutput.Bytes(), "RESUME_RESULT ")
	statsRaw, _ := json.Marshal(result["stats"])
	var stats Stats
	require.NoError(t, json.Unmarshal(statsRaw, &stats))
	require.Equal(t, batchSize, stats.Succeeded)
	require.Equal(t, 0, stats.Remaining)

	invocationData, err := os.ReadFile(filepath.Join(dir, "invocations.log"))
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(string(invocationData)), "\n")
	require.Len(t, lines, batchSize, "resumer executes every job once")
	seen := make(map[string]bool, len(lines))
	for _, line := range lines {
		require.False(t, seen[line], "job executed more than once after restart: %s", line)
		seen[line] = true
	}
}

// TestDurable_TwoProcessesShareOneBatch_ExecutedOnce is the literal two-process
// version of the duplicate-click scenario: two independent worker processes
// submit and run the same batch ID against one directory.
func TestDurable_TwoProcessesShareOneBatch_ExecutedOnce(t *testing.T) {
	dir := t.TempDir()
	binary := helperTestBinary(t)
	const batchSize = 6

	first, firstOutput := runHelperProcess(t, binary, "submit", dir, "cross-batch", batchSize, "DURABLE_PROCESS_TAG=p1")
	second, secondOutput := runHelperProcess(t, binary, "submit", dir, "cross-batch", batchSize, "DURABLE_PROCESS_TAG=p2")
	t.Cleanup(func() {
		_ = first.Process.Kill()
		_ = second.Process.Kill()
	})

	require.NoError(t, first.Wait(), "first submit process failed:\n%s", firstOutput.String())
	require.NoError(t, second.Wait(), "second submit process failed:\n%s", secondOutput.String())

	firstResult := parsePrefixedJSON(t, firstOutput.Bytes(), "SUBMIT_RESULT ")
	secondResult := parsePrefixedJSON(t, secondOutput.Bytes(), "SUBMIT_RESULT ")
	created := 0
	if firstResult["created"] == true {
		created++
	}
	if secondResult["created"] == true {
		created++
	}
	require.Equal(t, 1, created, "only one of the two processes creates the shared batch")

	invocationData, err := os.ReadFile(filepath.Join(dir, "invocations-cross.log"))
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(string(invocationData)), "\n")
	require.Len(t, lines, batchSize, "across both processes each recipient job runs exactly once")

	jobIDs := make(map[string]bool, batchSize)
	processes := make(map[string]int)
	for _, line := range lines {
		parts := strings.SplitN(line, " ", 2)
		require.Len(t, parts, 2)
		tag, jobID := parts[0], parts[1]
		require.False(t, jobIDs[jobID], "duplicate execution of %s", jobID)
		jobIDs[jobID] = true
		processes[tag]++
	}
	require.Len(t, jobIDs, batchSize)
	require.Contains(t, processes, "p1")
	require.Contains(t, processes, "p2")
}
