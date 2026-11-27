package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/ohno104dev/livechat-gateway/internal/config"
	"github.com/ohno104dev/livechat-gateway/internal/consul"
	"github.com/ohno104dev/livechat-gateway/internal/gateway"
	"github.com/ohno104dev/livechat-gateway/internal/redis"
	"github.com/ohno104dev/livechat-gateway/internal/token"
)

func main() {
	mode := flag.String("mode", "dev", "configuration file name without .toml")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, *mode); err != nil {
		slog.Error("service failed", "error", err)
		stop()

		os.Exit(1)
	}
}

func run(parent context.Context, mode string) error {
	cfg, err := config.NewConfig(mode)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	store := redis.NewRedisService(&cfg.Redis)
	defer store.Close()
	startup, done := context.WithTimeout(ctx, 5*time.Second)
	defer done()
	if err := store.Ping(startup); err != nil {
		return fmt.Errorf("redis ping: %w", err)
	}
	sub, err := store.Subscribe(startup)
	if err != nil {
		return fmt.Errorf("redis subscribe: %w", err)
	}
	defer sub.Close()
	node, err := os.Hostname()
	if err != nil {
		return err
	}
	serviceID := fmt.Sprintf("%s-%d-%d", node, os.Getpid(), time.Now().UnixNano())
	fmt.Println("serviceID: ", serviceID)
	manager := gateway.NewManager()
	router := gin.New()
	router.Use(gin.Recovery())
	router.GET("/health", gateway.HealthHandler(ctx))
	router.GET("/ws", gateway.ConnectHandler(manager, store, token.NewTokenService(cfg.WSSecret), ctx, node, serviceID))
	router.POST("/internal/rooms", gateway.UpdateRoomHandler(manager, store, ctx))
	server := &http.Server{Addr: net.JoinHostPort("", cfg.Port), Handler: router, ReadHeaderTimeout: 5 * time.Second}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	if cfg.Consul.URL != "" {
		discovery, err := consul.NewConsulService(&cfg.Consul)
		if err != nil {
			return err
		}
		port, _ := strconv.ParseUint(cfg.Port, 10, 16) // Validated by config.NewConfig.

		// The HTTP listener is already bound before advertising the service.
		if err := discovery.RegisterEntity(startup, node, cfg.Gateway.Address, cfg.Gateway.ServiceName, serviceID, uint16(port), nil); err != nil {
			return err
		}
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			if err := discovery.DeregisterEntity(cleanup, node, serviceID); err != nil {
				slog.Error("Consul deregistration failed", "error", err)
			}
		}()
	}
	failures := make(chan error, 2)
	var workers sync.WaitGroup
	workers.Go(func() { failures <- gateway.RunBus(ctx, sub, manager) })
	workers.Go(func() { failures <- server.Serve(listener) })
	select {
	case <-ctx.Done():
	case err = <-failures:
	}
	cancel()
	manager.BeginShutdown()
	shutdown, finish := context.WithTimeout(context.Background(), 10*time.Second)
	defer finish()
	shutdownErr := server.Shutdown(shutdown)
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	if shutdownErr != nil {
		_ = server.Close()
	}
	workers.Wait()
	return errors.Join(err, shutdownErr, manager.Wait(shutdown))
}
