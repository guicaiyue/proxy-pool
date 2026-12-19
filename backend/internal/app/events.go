package app

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const (
	// StreamSubscriberBuffer is the per-subscriber queue size. A slow consumer
	// that fills it is disconnected.
	StreamSubscriberBuffer = 64
	// StreamReplayWindow is the number of recent persisted events replayed for
	// Last-Event-ID. Older ids receive stream.gap first.
	StreamReplayWindow = 1000
)

type hubSubscriber struct {
	channels map[string]bool
	ch       chan StreamMessage
	done     chan struct{}
	mu       sync.Mutex
	closed   bool
}

func (s *hubSubscriber) send(msg StreamMessage) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	select {
	case s.ch <- msg:
		return true
	default:
		return false
	}
}

func (s *hubSubscriber) close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.done)
		close(s.ch)
	}
	s.mu.Unlock()
}

// Hub is the in-process EventBus implementation. It persists events through
// the store and fans them out to SSE subscribers. Logs are persisted and
// streamed without SSE ids.
type Hub struct {
	clock Clock
	store Store

	mu        sync.Mutex
	subs      map[*hubSubscriber]struct{}
	latestSeq int64
	seqLoaded bool
}

var _ EventBus = (*Hub)(nil)

// NewHub creates an event hub.
func NewHub(clock Clock, store Store) *Hub {
	return &Hub{clock: clock, store: store, subs: make(map[*hubSubscriber]struct{})}
}

// Publish persists evt (assigning seq) and broadcasts it.
func (h *Hub) Publish(ctx context.Context, evt domain.Event) error {
	if evt.At.IsZero() {
		evt.At = h.clock.Now()
	}
	stored, err := h.store.AppendEvent(ctx, evt)
	if err != nil {
		return err
	}
	if stored.Seq > 0 {
		evt.Seq = stored.Seq
	}
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	h.mu.Lock()
	if evt.Seq > h.latestSeq {
		h.latestSeq = evt.Seq
	}
	h.seqLoaded = true
	h.fanoutLocked(domain.EventChannel(evt.Type), StreamMessage{
		Event: evt.Type,
		ID:    evt.Seq,
		Data:  payload,
	})
	h.mu.Unlock()
	return nil
}

// PublishLog persists and streams a log entry without an SSE id.
func (h *Hub) PublishLog(ctx context.Context, entry domain.LogEntry) {
	if entry.At.IsZero() {
		entry.At = h.clock.Now()
	}
	stored, err := h.store.AppendLog(ctx, entry)
	if err == nil && stored.Seq > 0 {
		entry.Seq = stored.Seq
	}
	payload, err := json.Marshal(entry)
	if err != nil {
		return
	}
	h.mu.Lock()
	h.fanoutLocked(domain.ChannelLogs, StreamMessage{Event: domain.EventLog, Data: payload, Log: true})
	h.mu.Unlock()
}

// fanoutLocked sends to subscribers; a full subscriber is dropped. The caller
// holds h.mu.
func (h *Hub) fanoutLocked(channel string, msg StreamMessage) {
	for sub := range h.subs {
		if !sub.channels[channel] {
			continue
		}
		if !sub.send(msg) {
			// Slow consumer: disconnect it.
			delete(h.subs, sub)
			sub.close()
		}
	}
}

// LatestSeq returns the highest persisted event seq.
func (h *Hub) LatestSeq() int64 {
	h.mu.Lock()
	loaded, seq := h.seqLoaded, h.latestSeq
	h.mu.Unlock()
	if loaded {
		return seq
	}
	v, err := h.store.LatestEventSeq(context.Background())
	if err != nil {
		return seq
	}
	h.mu.Lock()
	if v > h.latestSeq {
		h.latestSeq = v
	}
	h.seqLoaded = true
	out := h.latestSeq
	h.mu.Unlock()
	return out
}

// Subscribe registers a subscriber. Unknown channel names are ignored; an
// empty channel list defaults to events,operations.
func (h *Hub) Subscribe(channels []string, lastEventID int64) (<-chan StreamMessage, func()) {
	set := make(map[string]bool)
	for _, ch := range channels {
		switch ch {
		case domain.ChannelEvents, domain.ChannelOperations, domain.ChannelLogs:
			set[ch] = true
		}
	}
	if len(set) == 0 {
		set[domain.ChannelEvents] = true
		set[domain.ChannelOperations] = true
	}
	sub := &hubSubscriber{
		channels: set,
		ch:       make(chan StreamMessage, StreamSubscriberBuffer),
		done:     make(chan struct{}),
	}
	h.mu.Lock()
	h.subs[sub] = struct{}{}
	h.mu.Unlock()

	if lastEventID > 0 && (set[domain.ChannelEvents] || set[domain.ChannelOperations]) {
		go h.replay(sub, lastEventID)
	}

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			h.mu.Lock()
			delete(h.subs, sub)
			h.mu.Unlock()
			sub.close()
		})
	}
	return sub.ch, unsub
}

func (h *Hub) replay(sub *hubSubscriber, lastEventID int64) {
	latest := h.LatestSeq()
	if lastEventID < latest-int64(StreamReplayWindow) {
		gap, err := json.Marshal(map[string]any{
			"latest_seq": latest,
			"window":     StreamReplayWindow,
		})
		if err == nil {
			select {
			case <-sub.done:
				return
			default:
			}
			if !sub.send(StreamMessage{Event: domain.EventStreamGap, Data: gap}) {
				return
			}
		}
	}
	events, err := h.store.ListEvents(context.Background(), lastEventID, StreamReplayWindow)
	if err != nil {
		return
	}
	for _, evt := range events {
		if evt.Seq <= lastEventID {
			continue
		}
		channel := domain.EventChannel(evt.Type)
		if !sub.channels[channel] {
			continue
		}
		payload, err := json.Marshal(evt)
		if err != nil {
			continue
		}
		select {
		case <-sub.done:
			return
		default:
		}
		if !sub.send(StreamMessage{Event: evt.Type, ID: evt.Seq, Data: payload}) {
			return
		}
	}
}
