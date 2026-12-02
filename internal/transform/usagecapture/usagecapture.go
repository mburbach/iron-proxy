// Package usagecapture implements a transform that records LLM token usage
// from upstream responses into audit annotations without buffering the body.
package usagecapture

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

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

// TransformResponse is a STUB: it does nothing yet.
func (u *UsageCapture) TransformResponse(_ context.Context, _ *transform.TransformContext, _ *http.Request, _ *http.Response) (*transform.TransformResult, error) {
	return &transform.TransformResult{Action: transform.ActionContinue}, nil
}
