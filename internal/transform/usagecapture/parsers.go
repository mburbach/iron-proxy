package usagecapture

import (
	"encoding/json"
	"strings"
)

// formatParser extracts usage for one provider API format. A fresh set of
// parsers is created per response, so implementations may keep state.
type formatParser interface {
	// name is the value of the usage_format annotation.
	name() string
	// claims reports whether an SSE event type belongs to this format.
	claims(eventType string) bool
	// wantsData reports whether onEvent needs the data of this event type.
	wantsData(eventType string) bool
	// onEvent receives the data of an SSE event for which wantsData is true.
	onEvent(eventType string, data []byte)
	// onBody receives a complete JSON body and reports whether it is a
	// response of this format.
	onBody(body []byte) bool
	// result returns the usage seen so far (nil if none) and the status.
	result() (usage map[string]any, status string)
}

func newParsers() []formatParser {
	return []formatParser{&openAIResponses{}, &anthropicMessages{}}
}

// openAIResponses parses the OpenAI Responses API. Streams end with a
// response.completed, response.incomplete or response.failed event carrying
// response.usage.
type openAIResponses struct {
	usage map[string]any
}

func (*openAIResponses) name() string { return "openai_responses" }

func (*openAIResponses) claims(eventType string) bool {
	return strings.HasPrefix(eventType, "response.")
}

func (*openAIResponses) wantsData(eventType string) bool {
	return eventType == "response.completed" || eventType == "response.incomplete" || eventType == "response.failed"
}

func (p *openAIResponses) onEvent(_ string, data []byte) {
	var ev struct {
		Response struct {
			Usage map[string]any `json:"usage"`
		} `json:"response"`
	}
	if json.Unmarshal(data, &ev) == nil && ev.Response.Usage != nil {
		p.usage = ev.Response.Usage
	}
}

func (p *openAIResponses) onBody(body []byte) bool {
	var resp struct {
		Object string         `json:"object"`
		Usage  map[string]any `json:"usage"`
	}
	if json.Unmarshal(body, &resp) != nil || resp.Object != "response" {
		return false
	}
	p.usage = resp.Usage
	return true
}

func (p *openAIResponses) result() (map[string]any, string) {
	if p.usage == nil {
		return nil, statusNone
	}
	return p.usage, statusComplete
}

// anthropicMessages parses the Anthropic Messages API. message_start carries
// the input usage, each message_delta overlays cumulative values, and
// message_stop ends the stream.
type anthropicMessages struct {
	usage   map[string]any
	stopped bool
}

func (*anthropicMessages) name() string { return "anthropic_messages" }

func (*anthropicMessages) claims(eventType string) bool {
	switch eventType {
	case "message_start", "message_delta", "message_stop",
		"content_block_start", "content_block_delta", "content_block_stop":
		return true
	}
	return false
}

func (*anthropicMessages) wantsData(eventType string) bool {
	switch eventType {
	case "message_start", "message_delta", "message_stop":
		return true
	}
	return false
}

func (p *anthropicMessages) onEvent(eventType string, data []byte) {
	if eventType == "message_stop" {
		p.stopped = true
		return
	}
	var ev struct {
		Message struct {
			Usage map[string]any `json:"usage"`
		} `json:"message"`
		Usage map[string]any `json:"usage"`
	}
	if json.Unmarshal(data, &ev) != nil {
		return
	}
	update := ev.Usage
	if eventType == "message_start" {
		update = ev.Message.Usage
	}
	if update == nil {
		return
	}
	if p.usage == nil {
		p.usage = make(map[string]any, len(update))
	}
	for k, v := range update {
		p.usage[k] = v
	}
}

func (p *anthropicMessages) onBody(body []byte) bool {
	var msg struct {
		Type  string         `json:"type"`
		Usage map[string]any `json:"usage"`
	}
	if json.Unmarshal(body, &msg) != nil || msg.Type != "message" {
		return false
	}
	p.usage = msg.Usage
	p.stopped = true
	return true
}

func (p *anthropicMessages) result() (map[string]any, string) {
	switch {
	case p.usage == nil:
		return nil, statusNone
	case p.stopped:
		return p.usage, statusComplete
	default:
		return p.usage, statusPartial
	}
}
