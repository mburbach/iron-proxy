package usagecapture

import (
	"bytes"
	"encoding/json"
	"sync"
)

// defaultMaxEventBytes caps the size of one SSE event's data or of a JSON body.
const defaultMaxEventBytes = 4 << 20

// Values of the usage_status annotation.
const (
	statusComplete            = "complete"
	statusPartial             = "partial"
	statusNone                = "none"
	statusTooLarge            = "too_large"
	statusUnsupportedEncoding = "unsupported_encoding"
)

type mode int

const (
	modeSSE mode = iota + 1
	modeJSON
)

// observer is an io.Writer that watches a response body as it streams past and
// extracts the provider's usage object. Write never fails and never blocks on
// anything but its own mutex, so it cannot break or delay the stream. Input it
// cannot parse is skipped; the resulting usage_status (none, partial or
// too_large) is how that shows up in the audit entry.
type observer struct {
	mu       sync.Mutex
	mode     mode
	maxBytes int
	parsers  []formatParser
	parser   formatParser // the detected format, nil until known
	tooLarge bool         // an event or body we needed exceeded maxBytes

	// SSE state.
	line         []byte // current line, capped at maxBytes plus slack
	lineOverflow bool   // the current line exceeded the cap and is being dropped
	event        sseEvent

	// JSON state.
	body         []byte
	bodyOverflow bool
}

// sseEvent is the event currently being assembled from lines.
type sseEvent struct {
	name     string
	data     []byte
	hasData  bool
	oversize bool // data exceeded maxBytes and was dropped
}

func newObserver(m mode, maxBytes int) *observer {
	return &observer{mode: m, maxBytes: maxBytes, parsers: newParsers()}
}

// Write implements io.Writer. It always reports the full write as successful.
func (o *observer) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.mode == modeJSON {
		o.writeJSON(p)
	} else {
		o.writeSSE(p)
	}
	return len(p), nil
}

func (o *observer) writeJSON(p []byte) {
	if o.bodyOverflow {
		return
	}
	if len(o.body)+len(p) > o.maxBytes {
		o.body = nil
		o.bodyOverflow = true
		o.tooLarge = true
		return
	}
	o.body = append(o.body, p...)
}

// lineSlack leaves room for the "data: " prefix and a trailing CR.
const lineSlack = 8

func (o *observer) writeSSE(p []byte) {
	for len(p) > 0 {
		chunk, rest, complete := bytes.Cut(p, []byte{'\n'})
		o.appendLine(chunk)
		p = rest
		if complete {
			o.endLine()
		} else {
			break
		}
	}
}

func (o *observer) appendLine(chunk []byte) {
	if o.lineOverflow {
		return
	}
	if room := o.maxBytes + lineSlack - len(o.line); len(chunk) > room {
		o.line = append(o.line, chunk[:room]...)
		o.lineOverflow = true
		return
	}
	o.line = append(o.line, chunk...)
}

func (o *observer) endLine() {
	line, overflow := bytes.TrimSuffix(o.line, []byte{'\r'}), o.lineOverflow
	o.handleLine(line, overflow)
	o.line = o.line[:0]
	o.lineOverflow = false
}

// handleLine processes one SSE line. A truncated (overflowing) line keeps its
// field name, which is all that is needed to flag an oversized data line.
func (o *observer) handleLine(line []byte, overflow bool) {
	if len(line) == 0 {
		o.dispatch()
		return
	}
	if line[0] == ':' {
		return // comment
	}
	field, value, _ := bytes.Cut(line, []byte{':'})
	value = bytes.TrimPrefix(value, []byte{' '})
	switch string(field) {
	case "event":
		o.event.name = string(value)
		o.selectParser(o.event.name)
	case "data":
		o.addData(value, overflow)
	}
}

// addData collects a data line unless the event is known to be irrelevant.
func (o *observer) addData(value []byte, overflow bool) {
	if !o.wantsData(o.event.name) || o.event.oversize {
		return
	}
	joined := len(o.event.data) + len(value)
	if o.event.hasData {
		joined++ // separating newline
	}
	if overflow || joined > o.maxBytes {
		o.event.data = nil
		o.event.hasData = true
		o.event.oversize = true
		return
	}
	if o.event.hasData {
		o.event.data = append(o.event.data, '\n')
	}
	o.event.hasData = true
	o.event.data = append(o.event.data, value...)
}

// wantsData reports whether the data of an event with this name must be
// collected. Events without a name are collected, their type is in the data.
func (o *observer) wantsData(name string) bool {
	if name == "" {
		return true
	}
	if o.parser != nil {
		return o.parser.wantsData(name)
	}
	for _, p := range o.parsers {
		if p.wantsData(name) {
			return true
		}
	}
	return false
}

// selectParser fixes the format on the first event type a parser claims.
func (o *observer) selectParser(eventType string) {
	if o.parser != nil || eventType == "" {
		return
	}
	for _, p := range o.parsers {
		if p.claims(eventType) {
			o.parser = p
			return
		}
	}
}

// dispatch hands the finished event to the parser.
func (o *observer) dispatch() {
	ev := o.event
	o.event = sseEvent{}
	if !ev.hasData {
		return
	}
	if ev.oversize {
		o.tooLarge = true
		return
	}
	name := ev.name
	if name == "" {
		var typed struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(ev.data, &typed) != nil {
			return
		}
		name = typed.Type
		o.selectParser(name)
	}
	if o.parser != nil && o.parser.wantsData(name) {
		o.parser.onEvent(name, ev.data)
	}
}

// annotations returns the audit annotations for the observed body. It is
// meant to run once, after the body has been fully delivered.
func (o *observer) annotations() map[string]any {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.mode == modeJSON && !o.bodyOverflow {
		for _, p := range o.parsers {
			if p.onBody(o.body) {
				o.parser = p
				break
			}
		}
		o.body = nil
	}

	status := statusNone
	var usage map[string]any
	if o.parser != nil {
		usage, status = o.parser.result()
	}
	if usage == nil && o.tooLarge {
		status = statusTooLarge
	}

	out := map[string]any{"usage_status": status}
	if o.parser != nil {
		out["usage_format"] = o.parser.name()
	}
	if usage != nil {
		out["usage"] = usage
	}
	return out
}
