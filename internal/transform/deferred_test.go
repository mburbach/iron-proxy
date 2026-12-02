package transform

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// deferredTransform registers deferred annotations in the request and/or
// response phase. fnReq/fnResp may be nil; immediate is set via Annotate.
type deferredTransform struct {
	name      string
	immediate map[string]any
	fnReq     func() map[string]any
	fnResp    func() map[string]any
}

func (d *deferredTransform) Name() string { return d.name }

func (d *deferredTransform) TransformRequest(_ context.Context, tctx *TransformContext, _ *http.Request) (*TransformResult, error) {
	if d.fnReq != nil {
		tctx.AnnotateDeferred(d.fnReq)
	}
	return &TransformResult{Action: ActionContinue}, nil
}

func (d *deferredTransform) TransformResponse(_ context.Context, tctx *TransformContext, _ *http.Request, _ *http.Response) (*TransformResult, error) {
	for k, v := range d.immediate {
		tctx.Annotate(k, v)
	}
	if d.fnResp != nil {
		tctx.AnnotateDeferred(d.fnResp)
	}
	return &TransformResult{Action: ActionContinue}, nil
}

// runDeferred runs the pipeline request and response phases and returns the
// result that has not been emitted yet.
func runDeferred(t *testing.T, p *Pipeline) *PipelineResult {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	wrapBody(req)
	resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: NewBufferedBody(nil, 0)}

	result := &PipelineResult{}
	tctx := &TransformContext{}
	_, err := p.ProcessRequest(context.Background(), tctx, req, &result.RequestTransforms)
	require.NoError(t, err)
	_, err = p.ProcessResponse(context.Background(), tctx, req, resp, &result.ResponseTransforms)
	require.NoError(t, err)
	return result
}

func TestAnnotateDeferred_EvaluatedAtEmitAudit(t *testing.T) {
	state := "before"
	calls := 0
	tr := &deferredTransform{name: "d", fnResp: func() map[string]any {
		calls++
		return map[string]any{"state": state}
	}}
	p := NewPipeline([]Transformer{tr}, BodyLimits{}, testLogger())
	var emitted *PipelineResult
	p.SetAuditFunc(func(r *PipelineResult) { emitted = r })

	result := runDeferred(t, p)
	require.Equal(t, 0, calls, "deferred func must not run while the trace is built")
	require.Nil(t, result.ResponseTransforms[0].Annotations)

	state = "after"
	p.EmitAudit(result)

	require.NotNil(t, emitted)
	require.Equal(t, 1, calls)
	require.Equal(t, map[string]any{"state": "after"}, emitted.ResponseTransforms[0].Annotations)
}

func TestAnnotateDeferred_MergedIntoRightTrace(t *testing.T) {
	tests := []struct {
		name       string
		transforms []Transformer
		wantReq    []map[string]any
		wantResp   []map[string]any
	}{
		{
			name: "response deferred keeps immediate annotations",
			transforms: []Transformer{
				&deferredTransform{name: "plain"},
				&deferredTransform{name: "d", immediate: map[string]any{"a": 1}, fnResp: func() map[string]any { return map[string]any{"b": 2} }},
			},
			wantReq:  []map[string]any{nil, nil},
			wantResp: []map[string]any{nil, {"a": 1, "b": 2}},
		},
		{
			name: "request and response deferred",
			transforms: []Transformer{
				&deferredTransform{name: "d1", fnReq: func() map[string]any { return map[string]any{"req": true} }},
				&deferredTransform{name: "d2", fnResp: func() map[string]any { return map[string]any{"resp": true} }},
			},
			wantReq:  []map[string]any{{"req": true}, nil},
			wantResp: []map[string]any{nil, {"resp": true}},
		},
		{
			name: "deferred returning nil map",
			transforms: []Transformer{
				&deferredTransform{name: "d", fnResp: func() map[string]any { return nil }},
			},
			wantReq:  []map[string]any{nil},
			wantResp: []map[string]any{nil},
		},
		{
			name: "deferred key overrides immediate key",
			transforms: []Transformer{
				&deferredTransform{name: "d", immediate: map[string]any{"k": "old"}, fnResp: func() map[string]any { return map[string]any{"k": "new"} }},
			},
			wantReq:  []map[string]any{nil},
			wantResp: []map[string]any{{"k": "new"}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := NewPipeline(tc.transforms, BodyLimits{}, testLogger())
			var emitted *PipelineResult
			p.SetAuditFunc(func(r *PipelineResult) { emitted = r })

			p.EmitAudit(runDeferred(t, p))

			require.NotNil(t, emitted)
			require.Len(t, emitted.RequestTransforms, len(tc.wantReq))
			require.Len(t, emitted.ResponseTransforms, len(tc.wantResp))
			for i, want := range tc.wantReq {
				require.Equal(t, want, emitted.RequestTransforms[i].Annotations, "request trace %d", i)
			}
			for i, want := range tc.wantResp {
				require.Equal(t, want, emitted.ResponseTransforms[i].Annotations, "response trace %d", i)
			}
		})
	}
}

func TestAnnotateDeferred_EmitWithoutAuditFuncDoesNotPanic(t *testing.T) {
	p := NewPipeline([]Transformer{&deferredTransform{name: "d", fnResp: func() map[string]any { return map[string]any{"x": 1} }}}, BodyLimits{}, testLogger())

	require.NotPanics(t, func() { p.EmitAudit(runDeferred(t, p)) })
}

// The deferred annotations must reach the OTLP log record, nested as a map.
func TestOTELAuditFunc_DeferredAnnotations(t *testing.T) {
	proc := &recordProcessor{}
	provider := sdklog.NewLoggerProvider(sdklog.WithProcessor(proc))
	state := "pending"
	tr := &deferredTransform{name: "usage_capture", fnResp: func() map[string]any {
		return map[string]any{
			"usage_status": state,
			"usage":        map[string]any{"input_tokens": 120, "input_tokens_details": map[string]any{"cached_tokens": 64}},
		}
	}}
	p := NewPipeline([]Transformer{tr}, BodyLimits{}, testLogger())
	p.SetAuditFunc(NewOTELAuditFunc(provider))

	result := runDeferred(t, p)
	result.Host = "api.openai.com"
	result.StartedAt = time.Now()
	state = "complete"
	p.EmitAudit(result)

	records := proc.Records()
	require.Len(t, records, 1)
	transforms := recordAttrs(records[0])["response_transforms"]
	require.Equal(t, attribute.SLICE, transforms.Type())
	require.Len(t, transforms.AsSlice(), 1)
	entry := mapFromValue(transforms.AsSlice()[0])
	require.Equal(t, "usage_capture", entry["name"].AsString())

	annotations := entry["annotations"]
	require.Equal(t, attribute.MAP, annotations.Type())
	annMap := mapFromValue(annotations)
	assert.Equal(t, "complete", annMap["usage_status"].AsString())
	usage := mapFromValue(annMap["usage"])
	assert.Equal(t, int64(120), usage["input_tokens"].AsInt64())
	details := mapFromValue(usage["input_tokens_details"])
	assert.Equal(t, int64(64), details["cached_tokens"].AsInt64())
}
