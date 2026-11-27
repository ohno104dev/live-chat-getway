package gateway

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/ohno104dev/livechat-gateway/internal/redis"
)

func HealthHandler(shutdown context.Context) gin.HandlerFunc {
	return func(c *gin.Context) {
		if shutdown.Err() != nil {
			c.Status(http.StatusServiceUnavailable)
			return
		}
		c.String(http.StatusOK, "OK")
	}
}

type UpdateRoomRequest struct {
	UserID string `json:"user_id" binding:"required"`
	RoomID string `json:"room_id" binding:"required"`
}

func UpdateRoomHandler(m *Manager, store *redis.RedisService, shutdown context.Context) gin.HandlerFunc {
	return func(c *gin.Context) {
		if shutdown.Err() != nil {
			c.Status(http.StatusServiceUnavailable)
			return
		}
		var req UpdateRoomRequest
		if c.ShouldBindJSON(&req) != nil {
			c.Status(http.StatusBadRequest)
			return
		}
		client := m.Client(req.UserID)
		if client == nil {
			c.Status(http.StatusConflict)
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), ioTimeout)
		defer cancel()
		_, err := m.JoinRoom(ctx, client, req.RoomID, func(ctx context.Context, room string) ([]MessagePayload, error) {
			history, err := store.GetRecentRoomMessages(ctx, room)
			if err != nil {
				return nil, err
			}
			if err := store.AddConnectionToRoom(ctx, req.UserID, room); err != nil {
				return nil, err
			}
			return history, nil
		})
		if err != nil {
			rollback, stop := context.WithTimeout(context.Background(), ioTimeout)
			defer stop()
			err = errors.Join(err, store.RemoveConnectionFromRoom(rollback, req.UserID, req.RoomID))
			slog.Error("join room failed", "user_id", req.UserID, "room_id", req.RoomID, "error", err)
			c.Status(http.StatusInternalServerError)
			return
		}
		c.Status(http.StatusOK)
	}
}
