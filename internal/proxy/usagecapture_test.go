package proxy

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ironsh/iron-proxy/internal/transform"
	_ "github.com/ironsh/iron-proxy/internal/transform/usagecapture"
)

const usageCaptureConfig = `rules:
  - host: 127.0.0.1
request_header: x-client-request-id
`

// startUsageCaptureProxy starts a proxy with the usage_capture transform and
// returns the plain HTTP address plus a channel carrying every emitted audit
// result.
func startUsageCaptureProxy(t *testing.T) (string, <-chan *transform.PipelineResult) {
	t.Helper()

	factory, err := transform.Lookup("usage_capture")
	require.NoError(t, err)
	tr, err := factory(mustYAMLNode(t, usageCaptureConfig), testLogger())
	require.NoError(t, err)

	p, httpAddr, _, _ := startProxyWithTransforms(t, []transform.Transformer{tr})

	audits := make(chan *transform.PipelineResult, 4)
	p.pipeline.Load().SetAuditFunc(func(r *transform.PipelineResult) { audits <- r })
	return httpAddr, audits
}

func usageFixture(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "transform", "usagecapture", "testdata", name))
	require.NoError(t, err)
	return string(data)
}

func waitAudit(t *testing.T, audits <-chan *transform.PipelineResult) *transform.PipelineResult {
	t.Helper()
	select {
	case r := <-audits:
		return r
	case <-time.After(5 * time.Second):
		require.FailNow(t, "no audit entry emitted")
		return nil
	}
}

func usageRequest(t *testing.T, httpAddr string, upstream *httptest.Server) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://%s/v1/responses", httpAddr), strings.NewReader(`{"model":"gpt-5"}`))
	require.NoError(t, err)
	req.Host = upstream.Listener.Addr().String()
	req.Header.Set("X-Client-Request-Id", "req-7")
	return req
}

func TestUsageCapture_SSEStreamNotDelayed(t *testing.T) {
	full := usageFixture(t, "openai_completed.sse")
	first, rest, found := strings.Cut(full, "\n\n")
	require.True(t, found)
	first += "\n\n"

	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, first) // test handler: a write error only means the client went away
		w.(http.Flusher).Flush()

		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = fmt.Fprint(w, rest) // test handler: see above
	}))
	defer upstream.Close()

	httpAddr, audits := startUsageCaptureProxy(t)

	resp, err := http.DefaultClient.Do(usageRequest(t, httpAddr, upstream))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// The first event must arrive while the upstream is still blocked.
	reader := bufio.NewReader(resp.Body)
	got := make(chan string, 1)
	readErr := make(chan error, 1)
	go func() {
		var sb strings.Builder
		for !strings.HasSuffix(sb.String(), "\n\n") {
			line, err := reader.ReadString('\n')
			sb.WriteString(line)
			if err != nil {
				readErr <- err
				return
			}
		}
		got <- sb.String()
	}()
	select {
	case ev := <-got:
		require.Equal(t, first, ev)
	case err := <-readErr:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		close(release)
		require.FailNow(t, "first SSE event was delayed until the upstream finished")
	}

	close(release)
	remaining, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, rest, string(remaining))
	require.Contains(t, string(remaining), "response.completed")

	result := waitAudit(t, audits)
	require.Len(t, result.ResponseTransforms, 1)
	ann := result.ResponseTransforms[0].Annotations
	require.Equal(t, "complete", ann["usage_status"])
	require.Equal(t, "openai_responses", ann["usage_format"])
	require.Equal(t, "req-7", ann["header:X-Client-Request-Id"])
	usage, ok := ann["usage"].(map[string]any)
	require.True(t, ok, "usage must be a map, got %T", ann["usage"])
	require.EqualValues(t, 120, usage["input_tokens"])
	require.EqualValues(t, 35, usage["output_tokens"])
	require.EqualValues(t, 155, usage["total_tokens"])
}

func TestUsageCapture_UpstreamAbortStillAudited(t *testing.T) {
	partial := usageFixture(t, "openai_aborted.sse")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return // test handler: nothing to report to, the client side assertions fail instead
		}
		defer conn.Close()
		_, _ = fmt.Fprintf(rw, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n", len(partial), partial) // test handler: write errors mean the client is gone
		_ = rw.Flush()                                                                                                                                        // test handler: see above
		// Closing the connection without the terminating chunk aborts the stream.
	}))
	defer upstream.Close()

	httpAddr, audits := startUsageCaptureProxy(t)

	resp, err := http.DefaultClient.Do(usageRequest(t, httpAddr, upstream))
	require.NoError(t, err)
	defer resp.Body.Close()
	// Depending on timing the client sees a clean EOF or an unexpected EOF;
	// both are fine, only the audit entry matters here.
	_, _ = io.ReadAll(resp.Body)

	result := waitAudit(t, audits)
	require.Len(t, result.ResponseTransforms, 1)
	ann := result.ResponseTransforms[0].Annotations
	require.Equal(t, "none", ann["usage_status"])
	require.NotContains(t, ann, "usage")
}
