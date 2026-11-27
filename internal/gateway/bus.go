package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	BatchInterval    = 100 * time.Millisecond
	MaxBatchMessages = 1024
	MaxBatchBytes    = 4 << 20
	MaxPayloadBytes  = 64 << 10
)

func RunBus(ctx context.Context, pubsub *redis.PubSub, manager *Manager) error {
	defer pubsub.Close()
	stream := pubsub.Channel(redis.WithChannelSize(256))

	return runBusStream(ctx, stream, manager)
}

func runBusStream(ctx context.Context, stream <-chan *redis.Message, m *Manager) error {
	ticker := time.NewTicker(BatchInterval)
	defer ticker.Stop()

	buffers := make(map[string][]MessagePayload)
	count, bytes := 0, 0
	flush := func() error {
		for room, messages := range buffers {
			if ctx.Err() != nil {
				return nil
			}
			if err := m.Publish(room, messages); err != nil {
				return err
			}
		}
		clear(buffers)
		count, bytes = 0, 0
		return nil
	}

	for {
		if ctx.Err() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := flush(); err != nil {
				return err
			}
		case msg, ok := <-stream:
			if !ok {
				if ctx.Err() != nil {
					return nil
				}
				return errors.New("redis subscription ended")
			}

			if msg == nil {
				continue
			}

			if len(msg.Payload) > MaxPayloadBytes {
				slog.Warn("redis message too large", "bytes", len(msg.Payload))
				continue
			}

			var payload MessagePayload

			var required struct {
				UserID    *string `json:"user_id"`
				UserName  *string `json:"user_name"`
				RoomID    *string `json:"room_id"`
				Content   *string `json:"content"`
				Timestamp *uint64 `json:"timestamp"`
			}
			if err := json.Unmarshal([]byte(msg.Payload), &required); err != nil || required.UserID == nil || required.UserName == nil || required.RoomID == nil || required.Content == nil || required.Timestamp == nil {
				slog.Warn("invalid redis message")
				continue
			}
			payload = MessagePayload{UserName: *required.UserName, UserID: *required.UserID, RoomID: *required.RoomID, Content: *required.Content, Timestamp: *required.Timestamp}
			if payload.RoomID == "" {
				slog.Warn("redis message has empty room")
				continue
			}

			buffers[payload.RoomID] = append(buffers[payload.RoomID], payload)
			count++
			bytes += len(msg.Payload)
			if count >= MaxBatchMessages || bytes >= MaxBatchBytes {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
}
