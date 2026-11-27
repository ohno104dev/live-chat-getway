package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestJoinBuffersRealtimeAfterHistory(t *testing.T) {
	m := NewManager()
	c, err := m.Register("u", "user")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Disconnect(c)
	if _, err := m.Register("u", "duplicate"); err == nil {
		t.Fatal("duplicate accepted")
	}
	_, err = m.JoinRoom(context.Background(), c, "room", func(context.Context, string) ([]MessagePayload, error) {
		err := m.Publish("room", []MessagePayload{{RoomID: "room", Content: "live", Timestamp: 2}})
		return []MessagePayload{{RoomID: "room", Content: "history", Timestamp: 1}}, err
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"history", "live"} {
		select {
		case data := <-c.Send:
			var batch roomMessages
			if err := json.Unmarshal(data, &batch); err != nil {
				t.Fatal(err)
			}
			if len(batch.Messages) != 1 || batch.Messages[0].Content != expected {
				t.Fatalf("unexpected batch: %s", data)
			}
		default:
			t.Fatal("missing batch")
		}
	}
}

func TestSlowClientAndShutdown(t *testing.T) {
	m := NewManager()
	c, _ := m.Register("u", "user")
	_, err := m.JoinRoom(context.Background(), c, "room", func(context.Context, string) ([]MessagePayload, error) { return nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	for range queueSize + 1 {
		if err := m.Publish("room", []MessagePayload{{Content: "message"}}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-c.Done():
	default:
		t.Fatal("slow client not cancelled")
	}
	m.BeginShutdown()
	if _, err := m.Register("other", "user"); !errors.Is(err, ErrClosing) {
		t.Fatalf("register during shutdown: %v", err)
	}
	m.Disconnect(c)
	if err := m.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestJoinCancelledByDisconnect(t *testing.T) {
	m := NewManager()
	c, err := m.Register("u", "user")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Disconnect(c)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err = m.JoinRoom(ctx, c, "room", func(loadCtx context.Context, _ string) ([]MessagePayload, error) {
		c.cancel()
		<-loadCtx.Done()
		return nil, loadCtx.Err()
	})
	if !errors.Is(err, ErrDisconnected) {
		t.Fatalf("expected disconnected, got %v", err)
	}
}

func TestJoinPreservesCallerCancellation(t *testing.T) {
	m := NewManager()
	c, err := m.Register("u", "user")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Disconnect(c)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err = m.JoinRoom(ctx, c, "room", func(context.Context, string) ([]MessagePayload, error) {
		cancel()
		return nil, ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if len(m.RoomUserNames("room")) != 0 {
		t.Fatal("cancelled join retained membership")
	}
}

func TestJoinDeduplicatesWithoutDroppingSameTimestamp(t *testing.T) {
	m := NewManager()
	c, err := m.Register("u", "user")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Disconnect(c)
	old := MessagePayload{RoomID: "room", Content: "history", Timestamp: 1}
	live := MessagePayload{RoomID: "room", Content: "live", Timestamp: 1}
	_, err = m.JoinRoom(t.Context(), c, "room", func(context.Context, string) ([]MessagePayload, error) {
		return []MessagePayload{old}, m.Publish("room", []MessagePayload{old, live})
	})
	if err != nil {
		t.Fatal(err)
	}
	<-c.Send // History comes first.
	var batch roomMessages
	if err := json.Unmarshal(<-c.Send, &batch); err != nil {
		t.Fatal(err)
	}
	if len(batch.Messages) != 1 || batch.Messages[0] != live {
		t.Fatalf("unexpected live messages: %+v", batch.Messages)
	}
}
