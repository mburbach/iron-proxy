// Package usagecapture implements a transform that records LLM token usage
// from upstream responses into audit annotations without buffering the body.
package usagecapture

import (
	"context"
	"fmt"
	"log/slog"
	"mime"
	"net/http"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/ironsh/iron-proxy/internal/hostmatch"
	"github.com/ironsh/iron-proxy/internal/transform"
)

func init() {
	transform.Register("usage_capture", factory)
}

type usageConfig struct {
	Rules         []hostmatch.RuleConfig `yaml:"rules"`
	RequestHeader string                 `yaml:"request_header"`
	MaxEventBytes int                    `yaml:"max_event_bytes"`
}

// UsageCapture reads token usage from matching upstream responses.
type UsageCapture struct {
	rules         []hostmatch.Rule
	requestHeader string
	maxEventBytes int
}

func factory(cfg yaml.Node, _ *slog.Logger) (transform.Transformer, error) {
	var c usageConfig
	if err := cfg.Decode(&c); err != nil {
		return nil, fmt.Errorf("parsing usage_capture config: %w", err)
	}
	return newFromConfig(c)
}

func newFromConfig(cfg usageConfig) (*UsageCapture, error) {
	if len(cfg.Rules) == 0 {
		return nil, fmt.Errorf("usage_capture: at least one rule is required")
	}
	if cfg.MaxEventBytes < 0 {
		return nil, fmt.Errorf("usage_capture: max_event_bytes must not be negative")
	}
	rules, err := hostmatch.CompileRules(cfg.Rules, "usage_capture")
	if err != nil {
		return nil, err
	}
	return &UsageCapture{rules: rules, requestHeader: cfg.RequestHeader, maxEventBytes: cfg.MaxEventBytes}, nil
}

func (u *UsageCapture) Name() string { return "usage_capture" }

func (u *UsageCapture) TransformRequest(_ context.Context, _ *transform.TransformContext, _ *http.Request) (*transform.TransformResult, error) {
	return &transform.TransformResult{Action: transform.ActionContinue}, nil
}

// TransformResponse attaches a usage observer to the response body. It never
// reads the body: the observer sees the bytes as the proxy streams them to the
// client, and its findings are added to the audit entry once that is done.
func (u *UsageCapture) TransformResponse(_ context.Context, tctx *transform.TransformContext, req *http.Request, resp *http.Response) (*transform.TransformResult, error) {
	continueResult := &transform.TransformResult{Action: transform.ActionContinue}
	if !hostmatch.MatchAnyRule(u.rules, req) {
		return continueResult, nil
	}

	if u.requestHeader != "" {
		if v := req.Header.Get(u.requestHeader); v != "" {
			tctx.Annotate("header:"+http.CanonicalHeaderKey(u.requestHeader), v)
		}
	}

	mode, ok := bodyMode(resp.Header.Get("Content-Type"))
	if !ok {
		return continueResult, nil
	}

	if enc := resp.Header.Get("Content-Encoding"); enc != "" && !strings.EqualFold(strings.TrimSpace(enc), "identity") {
		tctx.AnnotateDeferred(func() map[string]any {
			return map[string]any{"usage_status": statusUnsupportedEncoding}
		})
		return continueResult, nil
	}

	maxBytes := u.maxEventBytes
	if maxBytes == 0 {
		maxBytes = defaultMaxEventBytes
	}
	obs := newObserver(mode, maxBytes)
	transform.RequireBufferedBody(resp.Body).Tee(obs)
	tctx.AnnotateDeferred(obs.annotations)
	return continueResult, nil
}

// bodyMode maps a Content-Type header to the way its body is observed.
func bodyMode(contentType string) (mode, bool) {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return 0, false
	}
	switch mediaType {
	case "text/event-stream":
		return modeSSE, true
	case "application/json":
		return modeJSON, true
	}
	return 0, false
}
