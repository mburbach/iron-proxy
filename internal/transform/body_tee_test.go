package transform

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBufferedBody_Tee(t *testing.T) {
	const payload = "event: ping\ndata: {}\n\n"

	tests := []struct {
		name string
		// prepare returns the body to tee; it may buffer it first.
		prepare func(t *testing.T) *BufferedBody
	}{
		{"never buffered", func(t *testing.T) *BufferedBody {
			return NewBufferedBody(io.NopCloser(strings.NewReader(payload)), 0)
		}},
		{"buffered by earlier transform", func(t *testing.T) *BufferedBody {
			b := NewBufferedBody(io.NopCloser(strings.NewReader(payload)), 0)
			data, err := io.ReadAll(b)
			require.NoError(t, err)
			require.Equal(t, payload, string(data))
			b.Reset()
			return b
		}},
		{"from bytes", func(t *testing.T) *BufferedBody {
			return NewBufferedBodyFromBytes([]byte(payload))
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := tc.prepare(t)
			var observed bytes.Buffer
			b.Tee(&observed)

			delivered, err := io.ReadAll(b.StreamingReader())
			require.NoError(t, err)

			require.Equal(t, payload, string(delivered))
			require.Equal(t, payload, observed.String(), "observer must see every byte exactly once")
		})
	}
}

func TestBufferedBody_TeeThenLaterTransformBuffers(t *testing.T) {
	const payload = "hello streaming world"
	b := NewBufferedBody(io.NopCloser(strings.NewReader(payload)), 0)
	var observed bytes.Buffer
	b.Tee(&observed)

	// A later transform reads the body (buffering it) and the pipeline resets it.
	data, err := io.ReadAll(b)
	require.NoError(t, err)
	require.Equal(t, payload, string(data))
	b.Reset()

	delivered, err := io.ReadAll(b.StreamingReader())
	require.NoError(t, err)

	require.Equal(t, payload, string(delivered))
	require.Equal(t, payload, observed.String(), "observer must see every byte exactly once")
}

func TestBufferedBody_TeeMultipleObservers(t *testing.T) {
	const payload = "abcdef"
	b := NewBufferedBody(io.NopCloser(strings.NewReader(payload)), 0)
	var first, second bytes.Buffer
	b.Tee(&first)
	b.Tee(&second)

	delivered, err := io.ReadAll(b.StreamingReader())
	require.NoError(t, err)

	require.Equal(t, payload, string(delivered))
	require.Equal(t, payload, first.String())
	require.Equal(t, payload, second.String())
}

func TestBufferedBody_TeeDoesNotBuffer(t *testing.T) {
	b := NewBufferedBody(io.NopCloser(strings.NewReader("abc")), 0)

	b.Tee(io.Discard)

	require.Equal(t, -1, b.Len(), "Tee must not consume the body")
}

func TestBufferedBody_TeeSeesBytesAsTheyAreRead(t *testing.T) {
	pr, pw := io.Pipe()
	defer func() { _ = pr.Close() }() // closing the read end of an in-memory pipe cannot fail
	b := NewBufferedBody(pr, 0)
	var observed bytes.Buffer
	b.Tee(&observed)
	r := b.StreamingReader()

	go func() {
		_, _ = pw.Write([]byte("first")) // a pipe write error only means the reader is gone
	}()
	buf := make([]byte, 5)
	_, err := io.ReadFull(r, buf)
	require.NoError(t, err)

	require.Equal(t, "first", string(buf))
	require.Equal(t, "first", observed.String())
	require.NoError(t, pw.Close())
}
