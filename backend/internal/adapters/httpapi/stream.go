package httpapi

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// StreamEvents implements GET /api/v1/stream (Server-Sent Events).
//
// Channels default to events,operations; logs is opt-in. Persistent events
// carry an SSE id equal to their sequence number and Last-Event-ID triggers
// replay (or a stream.gap when older than the replay window). Log events are
// ephemeral and never replayed. A slow consumer is disconnected by the hub.
func (s *Server) StreamEvents(w http.ResponseWriter, r *http.Request, params gen.StreamEventsParams) {
	channels, err := parseChannels(derefString(params.Channels))
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}
	lastID, err := parseLastEventID(derefString(params.LastEventID), r)
	if err != nil {
		s.writeProblem(w, r, err)
		return
	}

	msgCh, unsubscribe := s.app.Bus().Subscribe(channels, lastID)
	defer unsubscribe()

	rc := http.NewResponseController(w)
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush()

	ticker := time.NewTicker(s.ping)
	defer ticker.Stop()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := w.Write([]byte(": ping\n\n")); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		case msg, ok := <-msgCh:
			if !ok {
				// Hub closed the subscriber: slow consumer or shutdown.
				return
			}
			if _, err := w.Write(formatSSEMessage(msg)); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}

func parseChannels(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return []string{domain.ChannelEvents, domain.ChannelOperations}, nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]bool, len(parts))
	for _, p := range parts {
		name := strings.ToLower(strings.TrimSpace(p))
		if name == "" {
			continue
		}
		switch name {
		case domain.ChannelEvents, domain.ChannelOperations, domain.ChannelLogs:
		default:
			return nil, app.ValidationErrorf("channels", "unknown channel %q (allowed: events, operations, logs)", name)
		}
		if !seen[name] {
			seen[name] = true
			out = append(out, name)
		}
	}
	if len(out) == 0 {
		return []string{domain.ChannelEvents, domain.ChannelOperations}, nil
	}
	return out, nil
}

func parseLastEventID(header string, r *http.Request) (int64, error) {
	raw := strings.TrimSpace(header)
	if raw == "" {
		// "after" is accepted as a convenience alias for the query string;
		// the spec uses the Last-Event-ID header.
		raw = strings.TrimSpace(r.URL.Query().Get("after"))
	}
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 {
		return 0, app.ValidationErrorf("Last-Event-ID", "Last-Event-ID must be a non-negative integer")
	}
	return v, nil
}

func formatSSEMessage(msg app.StreamMessage) []byte {
	var b strings.Builder
	event := msg.Event
	if msg.Log || event == domain.EventLog {
		event = domain.EventLog
	} else if msg.ID > 0 {
		fmt.Fprintf(&b, "id: %d\n", msg.ID)
	}
	if event != "" {
		fmt.Fprintf(&b, "event: %s\n", event)
	}
	data := string(msg.Data)
	if data == "" {
		data = "{}"
	}
	for _, line := range strings.Split(data, "\n") {
		b.WriteString("data: ")
		b.WriteString(line)
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
	return []byte(b.String())
}
