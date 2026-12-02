package usagecapture

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/ironsh/iron-proxy/internal/hostmatch"
	"github.com/ironsh/iron-proxy/internal/transform"
)

const testHost = "api.openai.com"

var errAbort = errors.New("upstream connection reset")

// countingReader counts the bytes read from the wrapped reader and optionally
// limits every Read to chunk bytes.
type countingReader struct {
	r     io.Reader
	chunk int
	n     int
}

func (c *countingReader) Read(p []byte) (int, error) {
	if c.chunk > 0 && len(p) > c.chunk {
		p = p[:c.chunk]
	}
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

func (c *countingReader) Close() error { return nil }

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	require.NoError(t, err)
	return data
}

func jsonMap(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal([]byte(s), &m))
	return m
}

func newUsageCapture(t *testing.T, cfg usageConfig) *UsageCapture {
	t.Helper()
	if cfg.Rules == nil {
		cfg.Rules = []hostmatch.RuleConfig{{Host: testHost}}
	}
	u, err := newFromConfig(cfg)
	require.NoError(t, err)
	return u
}

type input struct {
	host        string
	contentType string
	encoding    string
	headers     map[string]string
	body        []byte
	abort       bool // source returns an error after body instead of EOF
	chunk       int  // max bytes per source Read, 0 = unlimited
}

type outcome struct {
	annotations map[string]any // merged annotations of the usage_capture response trace
	delivered   []byte         // bytes the client would receive
	readErr     error
	readAfterTR int // bytes read from the source right after TransformResponse
	lenAfterTR  int // BufferedBody.Len right after the pipeline ran, -1 = unbuffered
	response    *http.Response
}

// run sends in through a one-transform pipeline the way the proxy does, reads
// the body for the client, and emits the audit entry.
func run(t *testing.T, u *UsageCapture, in input) outcome {
	t.Helper()
	if in.host == "" {
		in.host = testHost
	}

	req := httptest.NewRequest(http.MethodPost, "https://"+in.host+"/v1/responses", nil)
	for k, v := range in.headers {
		req.Header.Set(k, v)
	}
	req.Body = transform.NewBufferedBody(req.Body, 0)

	var src io.Reader = bytes.NewReader(in.body)
	if in.abort {
		src = io.MultiReader(src, &errReader{})
	}
	counter := &countingReader{r: src, chunk: in.chunk}

	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       transform.NewBufferedBody(counter, 0),
	}
	if in.contentType != "" {
		resp.Header.Set("Content-Type", in.contentType)
	}
	if in.encoding != "" {
		resp.Header.Set("Content-Encoding", in.encoding)
	}

	pl := transform.NewPipeline([]transform.Transformer{u}, transform.BodyLimits{}, nil)
	var emitted *transform.PipelineResult
	pl.SetAuditFunc(func(r *transform.PipelineResult) { emitted = r })

	result := &transform.PipelineResult{}
	tctx := &transform.TransformContext{}
	final, err := pl.ProcessResponse(context.Background(), tctx, req, resp, &result.ResponseTransforms)
	require.NoError(t, err)
	readAfterTR := counter.n
	lenAfterTR := transform.RequireBufferedBody(final.Body).Len()

	delivered, readErr := io.ReadAll(transform.RequireBufferedBody(final.Body).StreamingReader())

	pl.EmitAudit(result)
	require.NotNil(t, emitted)
	require.Len(t, emitted.ResponseTransforms, 1)

	return outcome{
		annotations: emitted.ResponseTransforms[0].Annotations,
		delivered:   delivered,
		readErr:     readErr,
		readAfterTR: readAfterTR,
		lenAfterTR:  lenAfterTR,
		response:    final,
	}
}

type errReader struct{}

func (*errReader) Read([]byte) (int, error) { return 0, errAbort }

var (
	openaiUsage = `{"input_tokens":120,"input_tokens_details":{"cached_tokens":64},"output_tokens":35,"output_tokens_details":{"reasoning_tokens":12},"total_tokens":155}`
	// message_start usage overlaid with the message_delta usage.
	anthropicUsage = `{"input_tokens":25,"cache_creation_input_tokens":100,"cache_read_input_tokens":50,"output_tokens":15}`
)

func TestUsageCapture_Formats(t *testing.T) {
	sse := "text/event-stream"
	tests := []struct {
		name        string
		fixture     string
		contentType string
		abort       bool
		wantStatus  string
		wantFormat  string
		wantUsage   string // empty: no usage key
	}{
		{"openai sse completed", "openai_completed.sse", sse, false, "complete", "openai_responses", openaiUsage},
		{"openai sse incomplete", "openai_incomplete.sse", sse, false, "complete", "openai_responses",
			`{"input_tokens":200,"input_tokens_details":{"cached_tokens":64},"output_tokens":35,"output_tokens_details":{"reasoning_tokens":12},"total_tokens":235}`},
		{"openai sse aborted", "openai_aborted.sse", sse, true, "none", "openai_responses", ""},
		{"anthropic sse full", "anthropic_full.sse", sse, false, "complete", "anthropic_messages", anthropicUsage},
		{"anthropic sse aborted after message_start", "anthropic_aborted.sse", sse, true, "partial", "anthropic_messages",
			`{"input_tokens":25,"cache_creation_input_tokens":100,"cache_read_input_tokens":50,"output_tokens":1}`},
		{"openai json", "openai.json", "application/json", false, "complete", "openai_responses", openaiUsage},
		{"anthropic json", "anthropic.json", "application/json; charset=utf-8", false, "complete", "anthropic_messages", anthropicUsage},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			u := newUsageCapture(t, usageConfig{})
			body := fixture(t, tc.fixture)

			out := run(t, u, input{contentType: tc.contentType, body: body, abort: tc.abort})

			require.Equal(t, tc.wantStatus, out.annotations["usage_status"])
			require.Equal(t, tc.wantFormat, out.annotations["usage_format"])
			if tc.wantUsage == "" {
				require.NotContains(t, out.annotations, "usage")
			} else {
				require.Equal(t, jsonMap(t, tc.wantUsage), out.annotations["usage"])
			}

			// The client receives exactly the upstream bytes.
			require.Equal(t, body, out.delivered)
			if tc.abort {
				require.ErrorIs(t, out.readErr, errAbort)
			} else {
				require.NoError(t, out.readErr)
			}
		})
	}
}

func TestUsageCapture_ChunkSizes(t *testing.T) {
	tests := []struct {
		name       string
		fixture    string
		cType      string
		wantUsage  string
		wantStatus string
	}{
		{"openai sse", "openai_completed.sse", "text/event-stream", openaiUsage, "complete"},
		{"anthropic sse", "anthropic_full.sse", "text/event-stream", anthropicUsage, "complete"},
		{"openai json", "openai.json", "application/json", openaiUsage, "complete"},
		{"anthropic json", "anthropic.json", "application/json", anthropicUsage, "complete"},
	}
	for _, tc := range tests {
		for _, chunk := range []int{1, 2, 7, 64, 4096} {
			t.Run(tc.name+"/chunk-"+itoa(chunk), func(t *testing.T) {
				u := newUsageCapture(t, usageConfig{})
				body := fixture(t, tc.fixture)

				out := run(t, u, input{contentType: tc.cType, body: body, chunk: chunk})

				require.Equal(t, tc.wantStatus, out.annotations["usage_status"])
				require.Equal(t, jsonMap(t, tc.wantUsage), out.annotations["usage"])
				require.Equal(t, body, out.delivered)
				require.NoError(t, out.readErr)
			})
		}
	}
}

func itoa(n int) string {
	b, err := json.Marshal(n)
	if err != nil {
		panic(err) // marshaling an int cannot fail
	}
	return string(b)
}

func TestUsageCapture_TooLarge(t *testing.T) {
	tests := []struct {
		name        string
		fixture     string
		contentType string
	}{
		{"openai sse event", "openai_completed.sse", "text/event-stream"},
		{"openai json body", "openai.json", "application/json"},
		{"anthropic json body", "anthropic.json", "application/json"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			u := newUsageCapture(t, usageConfig{MaxEventBytes: 40})
			body := fixture(t, tc.fixture)

			out := run(t, u, input{contentType: tc.contentType, body: body})

			require.Equal(t, "too_large", out.annotations["usage_status"])
			require.NotContains(t, out.annotations, "usage")
			require.Equal(t, body, out.delivered)
			require.NoError(t, out.readErr)
		})
	}
}

// An oversized event after usage was seen must not downgrade the result.
func TestUsageCapture_OversizedEventAfterUsageKeepsStatus(t *testing.T) {
	big := strings.Repeat("x", 300)
	tests := []struct {
		name       string
		body       string
		wantStatus string
	}{
		{
			"anthropic partial",
			"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":25}}}\n\n" +
				"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"text\":\"" + big + "\"}}\n\n",
			"partial",
		},
		{
			"openai complete",
			"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1}}}\n\n" +
				"event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"pad\":\"" + big + "\"}\n\n",
			"complete",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			u := newUsageCapture(t, usageConfig{MaxEventBytes: 200})

			out := run(t, u, input{contentType: "text/event-stream", body: []byte(tc.body)})

			require.Equal(t, tc.wantStatus, out.annotations["usage_status"])
			require.Contains(t, out.annotations, "usage")
			require.Equal(t, tc.body, string(out.delivered))
		})
	}
}

func TestUsageCapture_UnsupportedEncoding(t *testing.T) {
	u := newUsageCapture(t, usageConfig{})
	body := []byte("\x1f\x8b\x08\x00 not really gzip but opaque to the transform")

	out := run(t, u, input{contentType: "text/event-stream", encoding: "gzip", body: body})

	require.Equal(t, "unsupported_encoding", out.annotations["usage_status"])
	require.NotContains(t, out.annotations, "usage")
	require.Equal(t, body, out.delivered)
}

func TestUsageCapture_IdentityEncodingIsParsed(t *testing.T) {
	u := newUsageCapture(t, usageConfig{})

	out := run(t, u, input{contentType: "application/json", encoding: "identity", body: fixture(t, "openai.json")})

	require.Equal(t, "complete", out.annotations["usage_status"])
}

func TestUsageCapture_OtherContentTypeNoUsageAnnotations(t *testing.T) {
	u := newUsageCapture(t, usageConfig{})
	body := []byte("<html>hello</html>")

	out := run(t, u, input{contentType: "text/html", body: body})

	require.NotContains(t, out.annotations, "usage_status")
	require.NotContains(t, out.annotations, "usage_format")
	require.NotContains(t, out.annotations, "usage")
	require.Equal(t, body, out.delivered)
}

func TestUsageCapture_NonMatchingHost(t *testing.T) {
	u := newUsageCapture(t, usageConfig{RequestHeader: "x-client-request-id"})
	body := fixture(t, "openai_completed.sse")

	out := run(t, u, input{
		host:        "example.com",
		contentType: "text/event-stream",
		headers:     map[string]string{"X-Client-Request-Id": "abc"},
		body:        body,
	})

	require.Empty(t, out.annotations)
	require.Equal(t, body, out.delivered)
}

func TestUsageCapture_RequestHeader(t *testing.T) {
	tests := []struct {
		name    string
		headers map[string]string
		want    any
	}{
		{"present", map[string]string{"X-Client-Request-Id": "req-42"}, "req-42"},
		{"absent", nil, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			u := newUsageCapture(t, usageConfig{RequestHeader: "x-client-request-id"})

			out := run(t, u, input{contentType: "application/json", headers: tc.headers, body: fixture(t, "openai.json")})

			if tc.want == nil {
				require.NotContains(t, out.annotations, "header:X-Client-Request-Id")
			} else {
				require.Equal(t, tc.want, out.annotations["header:X-Client-Request-Id"])
			}
			require.Equal(t, "complete", out.annotations["usage_status"])
		})
	}
}

func TestFactory(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{"valid", "rules:\n  - host: api.openai.com\nrequest_header: x-client-request-id\nmax_event_bytes: 1024\n", ""},
		{"valid defaults", "rules:\n  - host: api.openai.com\n", ""},
		{"missing rules", "request_header: x-request-id\n", "rule"},
		{"empty rules", "rules: []\n", "rule"},
		{"negative max_event_bytes", "rules:\n  - host: api.openai.com\nmax_event_bytes: -1\n", "max_event_bytes"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var node yaml.Node
			require.NoError(t, yaml.Unmarshal([]byte(tc.yaml), &node))
			require.NotEmpty(t, node.Content)

			tr, err := factory(*node.Content[0], nil)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "usage_capture", tr.Name())
		})
	}
}

func TestUsageCapture_TransformRequestContinues(t *testing.T) {
	u := newUsageCapture(t, usageConfig{})
	req := httptest.NewRequest(http.MethodPost, "https://"+testHost+"/v1/responses", nil)
	tctx := &transform.TransformContext{}

	res, err := u.TransformRequest(context.Background(), tctx, req)
	require.NoError(t, err)
	require.Equal(t, transform.ActionContinue, res.Action)
	require.Nil(t, tctx.DrainAnnotations())
}

func TestUsageCapture_DoesNotReadBody(t *testing.T) {
	tests := []struct {
		name        string
		fixture     string
		contentType string
	}{
		{"sse", "openai_completed.sse", "text/event-stream"},
		{"json", "openai.json", "application/json"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			u := newUsageCapture(t, usageConfig{})
			body := fixture(t, tc.fixture)

			out := run(t, u, input{contentType: tc.contentType, body: body})

			require.Equal(t, 0, out.readAfterTR, "TransformResponse must not read the upstream body")
			require.Equal(t, -1, out.lenAfterTR, "body must stay unbuffered")
			require.Equal(t, "complete", out.annotations["usage_status"])
			require.Equal(t, body, out.delivered)
		})
	}
}
