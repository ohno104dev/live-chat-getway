package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ohno104dev/livechat-gateway/internal/config"
	"github.com/redis/go-redis/v9"
)

const (
	messageChannel = "live-chat-channel"
	recentLimit    = 20
)

type ConnectionRecord struct {
	Node      string
	ServiceID string
}

type MessagePayload struct {
	UserID    string `json:"user_id"`
	UserName  string `json:"user_name"`
	RoomID    string `json:"room_id"`
	Content   string `json:"content"`
	Timestamp uint64 `json:"timestamp"`
}

type RedisService struct {
	client *redis.ClusterClient
}

func NewRedisService(cfg *config.RedisConfig) *RedisService {
	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    cfg.URLs,
		Password: cfg.Password,
	})

	return &RedisService{
		client: client,
	}
}

func (s *RedisService) Close() error {
	return s.client.Close()
}

func (s *RedisService) Ping(ctx context.Context) error {
	return s.client.Ping(ctx).Err()
}

func (s *RedisService) connectionGatewayKey(userID string) string {
	return fmt.Sprintf("gateway:%s", userID)
}

func (s *RedisService) connectionRoomsKey(userID string) string {
	return fmt.Sprintf("rooms:%s", userID)
}

func (s *RedisService) roomRecentMessageKey(roomID string) string {
	return fmt.Sprintf("room:%s:recent_messages", roomID)
}

func (s *RedisService) GetConnectionRecord(ctx context.Context, userID string) (*ConnectionRecord, error) {
	key := s.connectionGatewayKey(userID)

	value, err := s.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("get connection record error: %w", err)
	}

	node, serviceID, ok := strings.Cut(value, ":")
	if !ok || node == "" || serviceID == "" || strings.Contains(serviceID, ":") {
		return nil, errors.New("invalid connection record format")
	}

	return &ConnectionRecord{
		Node:      node,
		ServiceID: serviceID,
	}, nil
}

func (s *RedisService) IsConnectionInRoom(
	ctx context.Context,
	userID string,
	roomID string,
) (bool, error) {
	key := s.connectionRoomsKey(userID)

	exists, err := s.client.SIsMember(ctx, key, roomID).Result()
	if err != nil {
		return false, fmt.Errorf("check room membership error: %w", err)
	}

	return exists, nil
}

func (s *RedisService) PublishMessage(ctx context.Context, payload *MessagePayload) error {
	if payload == nil {
		return errors.New("message payload is required")
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal message error: %w", err)
	}

	if err := s.updateRoomRecentMessage(ctx, payload.RoomID, data); err != nil {
		return err
	}

	if err := s.client.Publish(ctx, messageChannel, data).Err(); err != nil {
		return fmt.Errorf("publish message error: %w", err)
	}

	return nil
}

func (s *RedisService) updateRoomRecentMessage(
	ctx context.Context,
	roomID string,
	data []byte,
) error {
	key := s.roomRecentMessageKey(roomID)

	_, err := s.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.LPush(ctx, key, data)
		pipe.LTrim(ctx, key, 0, recentLimit-1)
		return nil
	})
	if err != nil {
		return fmt.Errorf("update recent messages error: %w", err)
	}

	return nil
}

func (s *RedisService) Subscribe(ctx context.Context) (*redis.PubSub, error) {
	sub := s.client.Subscribe(ctx, messageChannel)
	if _, err := sub.Receive(ctx); err != nil {
		sub.Close()
		return nil, err
	}
	return sub, nil
}

func (s *RedisService) RegisterConnection(ctx context.Context, userID string, record ConnectionRecord) error {
	ok, err := s.client.SetNX(ctx, s.connectionGatewayKey(userID), record.Node+":"+record.ServiceID, 0).Result()
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("connection already registered")
	}
	return nil
}

func (s *RedisService) ReleaseConnection(ctx context.Context, userID string, record ConnectionRecord) error {
	return s.client.Eval(ctx, `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0`, []string{s.connectionGatewayKey(userID)}, record.Node+":"+record.ServiceID).Err()
}

func (s *RedisService) DeleteConnectionRooms(ctx context.Context, userID string) error {
	return s.client.Del(ctx, s.connectionRoomsKey(userID)).Err()
}

func (s *RedisService) GetRecentRoomMessages(ctx context.Context, roomID string) ([]MessagePayload, error) {
	values, err := s.client.LRange(ctx, s.roomRecentMessageKey(roomID), 0, recentLimit-1).Result()
	if err != nil {
		return nil, err
	}
	result := make([]MessagePayload, 0, len(values))
	for _, value := range slices.Backward(values) {
		var message MessagePayload
		if err := json.Unmarshal([]byte(value), &message); err != nil {
			return nil, err
		}
		result = append(result, message)
	}
	return result, nil
}

func (s *RedisService) AddConnectionToRoom(ctx context.Context, userID, roomID string) error {
	return s.client.SAdd(ctx, s.connectionRoomsKey(userID), roomID).Err()
}

func (s *RedisService) RemoveConnectionFromRoom(ctx context.Context, userID, roomID string) error {
	return s.client.SRem(ctx, s.connectionRoomsKey(userID), roomID).Err()
}
