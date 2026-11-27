package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	redisstore "github.com/ohno104dev/livechat-gateway/internal/redis"
	"github.com/ohno104dev/livechat-gateway/internal/token"
)

const (
	ioTimeout         = 5 * time.Second
	heartbeatInterval = 15 * time.Second
	pongTimeout       = 10 * time.Second
)

func ConnectHandler(
	manager *Manager,
	redis *redisstore.RedisService,
	tokens *token.TokenService,
	shutdown context.Context,
	node, serviceID string,
) gin.HandlerFunc {
	return func(c *gin.Context) {
		if shutdown.Err() != nil {
			c.Status(http.StatusServiceUnavailable)
			return
		}

		identity, err := tokens.VerifyWSToken(c.Query("token"))
		if err != nil {
			c.Status(http.StatusUnauthorized)
			return
		}
		if identity.UserID == "" {
			c.Status(http.StatusBadRequest)
			return
		}
		if manager.IsRegistered(identity.UserID) {
			c.Status(http.StatusConflict)
			return
		}

		// Set OriginPatterns to your actual frontend hosts in production.
		conn, err := websocket.Accept(c.Writer, c.Request, &websocket.AcceptOptions{
			OriginPatterns: []string{"localhost:*"},
		})
		if err != nil {
			return
		}

		// Gin handler owns this connection until cleanup completes.
		record := redisstore.ConnectionRecord{Node: node, ServiceID: serviceID}
		handleSocket(shutdown, conn, manager, redis, identity, record)
	}
}

func handleSocket(
	shutdown context.Context,
	conn *websocket.Conn,
	manager *Manager,
	redis *redisstore.RedisService,
	identity *token.TokenPayload,
	record redisstore.ConnectionRecord,
) {
	client, err := manager.Register(identity.UserID, identity.UserName)
	if err != nil {
		_ = conn.Close(websocket.StatusPolicyViolation, "already connected")
		return
	}
	stop := context.AfterFunc(shutdown, client.cancel)
	defer stop()
	ctx := client.ctx

	registered := false
	defer func() {
		manager.StopClient(client)
		closeSocket(conn)
		if !registered {
			manager.Disconnect(client)
			return
		}
		if err := cleanupConnection(manager, redis, client, identity, record); err != nil {
			slog.Error("connection cleanup failed", "user_id", identity.UserID, "error", err)
		}
	}()

	registerCtx, done := context.WithTimeout(ctx, ioTimeout)
	err = redis.RegisterConnection(registerCtx, identity.UserID, record)
	done()
	if err != nil {
		slog.Warn("register connection failed", "error", err)
		return
	}

	registered = true
	if err := runConnected(ctx, conn, client.Send); err != nil && !errors.Is(err, context.Canceled) {
		slog.Info("websocket disconnected", "user_id", identity.UserID, "error", err)
	}
}

func runConnected(ctx context.Context, conn *websocket.Conn, outgoing <-chan []byte) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()

	// A continuous reader is necessary for coder/websocket to process control frames.
	readErr := make(chan error, 1)
	workers.Go(func() {
		for {
			_, _, err := conn.Read(ctx)
			if err != nil {
				readErr <- err
				return
			}
			// Application messages from the client are ignored by this gateway.
		}
	})

	pingErr := make(chan error, 1)
	workers.Go(func() {
		ticker := time.NewTicker(heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				pingCtx, stop := context.WithTimeout(ctx, pongTimeout)
				err := conn.Ping(pingCtx)
				stop()
				if err != nil {
					pingErr <- fmt.Errorf("pong timeout: %w", err)
					return
				}
			}
		}
	})

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-readErr:
			return err
		case err := <-pingErr:
			return err
		case msg, ok := <-outgoing:
			if !ok {
				return nil
			}
			writeCtx, stop := context.WithTimeout(ctx, ioTimeout)
			err := conn.Write(writeCtx, websocket.MessageText, msg)
			stop()
			if err != nil {
				return fmt.Errorf("websocket write: %w", err)
			}
		}
	}
}

func closeSocket(conn *websocket.Conn) {
	// Close performs the close handshake with a bounded library timeout.
	_ = conn.Close(websocket.StatusGoingAway, "Connection closing")
}

func cleanupConnection(
	manager *Manager,
	redis *redisstore.RedisService,
	client *Client,
	identity *token.TokenPayload,
	record redisstore.ConnectionRecord,
) error {
	// StopClient must verify pointer identity to protect replacement connections.
	if !manager.StopClient(client) {
		return nil
	}
	defer manager.Disconnect(client)

	roomsCtx, cancelRooms := context.WithTimeout(context.Background(), ioTimeout)
	roomsErr := redis.DeleteConnectionRooms(roomsCtx, identity.UserID)
	cancelRooms()

	releaseCtx, cancelRelease := context.WithTimeout(context.Background(), ioTimeout)
	releaseErr := redis.ReleaseConnection(releaseCtx, identity.UserID, record)
	cancelRelease()

	return errors.Join(roomsErr, releaseErr)
}
