package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/ohno104dev/livechat-gateway/internal/redis"
)

const (
	queueSize = 256
)

var (
	ErrClosing       = errors.New("gateway is shutting down")
	ErrNotFound      = errors.New("connection not found")
	ErrDisconnected  = errors.New("connection closed or replaced")
	ErrJoinCancelled = errors.New("room join cancelled")
	ErrQueueFull     = errors.New("outgoing queue full")
)

type joinBuffer struct {
	roomID   string
	messages []MessagePayload
}

// MessagePayload is shared with Redis so history and live messages use one schema.
type MessagePayload = redis.MessagePayload

type roomMessages struct {
	RoomID   string           `json:"room_id"`
	Messages []MessagePayload `json:"messages"`
}

type Manager struct {
	wg      sync.WaitGroup
	mu      sync.RWMutex
	closing bool
	clients map[string]*Client
	rooms   map[string]map[*Client]struct{}
}

type Client struct {
	UserID   string
	UserName string
	Send     chan []byte
	ctx      context.Context
	cancel   context.CancelFunc
	joinMu   sync.Mutex
	rooms    map[string]struct{}
	joining  *joinBuffer
}

func (c *Client) Done() <-chan struct{} { return c.ctx.Done() }

func NewManager() *Manager {
	return &Manager{
		clients: make(map[string]*Client),
		rooms:   make(map[string]map[*Client]struct{}),
	}
}

func (m *Manager) Register(userID, userName string) (*Client, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closing {
		return nil, ErrClosing
	}

	if _, ok := m.clients[userID]; ok {
		return nil, errors.New("connection already registered")
	}

	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		UserID: userID, UserName: userName,
		Send: make(chan []byte, queueSize),
		ctx:  ctx, cancel: cancel,
		rooms: make(map[string]struct{}),
	}
	m.clients[userID] = c
	m.wg.Add(1)

	return c, nil
}

type LoadHistoryFunc func(context.Context, string) ([]MessagePayload, error)

func (m *Manager) JoinRoom(ctx context.Context, c *Client, roomID string, load LoadHistoryFunc) (bool, error) {
	if c == nil || load == nil {
		return false, errors.New("client and history loader are required")
	}

	c.joinMu.Lock()
	defer c.joinMu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}

	if err := c.ctx.Err(); err != nil {
		return false, ErrDisconnected
	}

	started, err := m.beginJoin(c, roomID)
	if err != nil || !started {
		return false, err
	}

	loadCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	defer cancel()
	history, loadErr := load(loadCtx, roomID)
	stop()
	cancel()

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.clients[c.UserID] != c || c.ctx.Err() != nil {
		return false, ErrDisconnected
	}

	if c.joining == nil || c.joining.roomID != roomID {
		return false, ErrJoinCancelled
	}

	buffer := c.joining
	c.joining = nil

	if err := ctx.Err(); err != nil {
		m.removeRoomLocked(c, roomID)
		return false, err
	}

	if loadErr != nil {
		m.removeRoomLocked(c, roomID)
		return false, fmt.Errorf("load history: %w", loadErr)
	}

	if len(history) > 0 {
		seen := make(map[MessagePayload]struct{}, len(history))
		for _, msg := range history {
			seen[msg] = struct{}{}
		}
		filtered := buffer.messages[:0]
		for _, msg := range buffer.messages {
			if _, exists := seen[msg]; !exists {
				filtered = append(filtered, msg)
			}
		}
		buffer.messages = filtered
	}

	var historyData, realtimeData []byte
	if len(history) > 0 {
		historyData, err = json.Marshal(roomMessages{RoomID: roomID, Messages: history})
		if err != nil {
			m.removeRoomLocked(c, roomID)
			return false, err
		}
	}

	if len(buffer.messages) > 0 {
		realtimeData, err = json.Marshal(roomMessages{RoomID: roomID, Messages: buffer.messages})
		if err != nil {
			m.removeRoomLocked(c, roomID)
			return false, err
		}
	}

	for _, data := range [][]byte{historyData, realtimeData} {
		if len(data) == 0 {
			continue
		}
		if !trySend(c, data) {
			c.cancel()
			m.removeRoomLocked(c, roomID)
			return false, ErrQueueFull
		}
	}

	return true, nil
}

func trySend(c *Client, data []byte) bool {
	if c.ctx.Err() != nil {
		return false
	}
	select {
	case c.Send <- data:
		return true
	default:
		return false
	}
}

func (m *Manager) removeRoomLocked(c *Client, roomID string) {
	delete(c.rooms, roomID)
	if members := m.rooms[roomID]; members != nil {
		delete(members, c)
		if len(members) == 0 {
			delete(m.rooms, roomID)
		}
	}
}

func (m *Manager) LeaveRoom(c *Client, roomID string) {
	if c == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.clients[c.UserID] != c {
		return
	}
	if c.joining != nil && c.joining.roomID == roomID {
		c.joining = nil
	}
	m.removeRoomLocked(c, roomID)
}

func (m *Manager) Disconnect(c *Client) {
	if c == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.clients[c.UserID] != c {
		return
	}
	delete(m.clients, c.UserID)
	defer m.wg.Done()
	c.cancel()
	for roomID := range c.rooms {
		m.removeRoomLocked(c, roomID)
	}
	c.joining = nil
}

func (m *Manager) StopClient(c *Client) bool {
	if c == nil {
		return true
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if existing := m.clients[c.UserID]; existing != nil && existing != c {
		return false
	}

	c.cancel()
	return true
}

func (m *Manager) Publish(roomID string, messages []MessagePayload) error {
	if len(messages) == 0 {
		return nil
	}
	data, err := json.Marshal(roomMessages{RoomID: roomID, Messages: messages})
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing {
		return nil
	}

	for c := range m.rooms[roomID] {
		if c.ctx.Err() != nil {
			continue
		}
		if c.joining != nil && c.joining.roomID == roomID {
			if len(c.joining.messages)+len(messages) > cap(c.Send) {
				c.cancel()
			} else {
				c.joining.messages = append(c.joining.messages, messages...)
			}
			continue
		}
		if !trySend(c, data) {
			c.cancel()
		}
	}

	return nil
}

func (m *Manager) BeginShutdown() []*Client {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.closing = true
	result := make([]*Client, 0, len(m.clients))
	for _, c := range m.clients {
		c.cancel()
		result = append(result, c)
	}

	return result
}

func (m *Manager) IsRegistered(userID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	c := m.clients[userID]
	return c != nil && c.ctx.Err() == nil
}

func (m *Manager) RoomUserNames(roomID string) []string {
	m.mu.RLock()

	clients := m.rooms[roomID]
	names := make([]string, 0, len(clients))

	for c := range clients {
		if c.ctx.Err() == nil {
			names = append(names, c.UserName)
		}
	}

	m.mu.RUnlock()
	slices.Sort(names)
	return names
}

func (m *Manager) Client(userID string) *Client {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.clients[userID]
}

// Wait waits for socket handlers to finish Redis cleanup after BeginShutdown.
func (m *Manager) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() { m.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) beginJoin(c *Client, roomID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing {
		return false, ErrClosing
	}

	if m.clients[c.UserID] != c || c.ctx.Err() != nil {
		return false, ErrDisconnected
	}

	if _, ok := c.rooms[roomID]; ok {
		return false, nil
	}

	c.rooms[roomID] = struct{}{}
	c.joining = &joinBuffer{roomID: roomID}
	if m.rooms[roomID] == nil {
		m.rooms[roomID] = make(map[*Client]struct{})
	}
	m.rooms[roomID][c] = struct{}{}

	return true, nil
}
