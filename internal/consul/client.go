package consul

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/hashicorp/consul/api"
	"github.com/ohno104dev/livechat-gateway/internal/config"
)

type ConsulService struct {
	client *api.Client
}

func NewConsulService(cfg *config.ConsulConfig) (*ConsulService, error) {
	c, err := api.NewClient(&api.Config{
		Address: cfg.URL,
		Token:   cfg.Token,
	})
	if err != nil {
		return nil, err
	}

	return &ConsulService{client: c}, nil
}

func (s *ConsulService) GetServiceNodes(ctx context.Context, service string) ([]*api.ServiceEntry, error) {
	nodes, _, err := s.client.Health().Service(
		service,
		"",
		true,
		(&api.QueryOptions{}).WithContext(ctx),
	)

	if err != nil {
		return nil, fmt.Errorf("get service nodes error: %w", err)
	}

	return nodes, nil
}

func (s *ConsulService) GetServiceURL(
	ctx context.Context,
	node string,
	service string,
	serviceID string,
) (string, error) {
	nodes, err := s.GetServiceNodes(ctx, service)
	if err != nil {
		return "", err
	}

	for _, n := range nodes {
		if n.Node.Node != node || n.Service.ID != serviceID {
			continue
		}

		address := n.Service.Address
		if address == "" {
			address = n.Node.Address
		}

		host := net.JoinHostPort(
			address,
			strconv.Itoa(n.Service.Port),
		)

		return (&url.URL{
			Scheme: "http",
			Host:   host,
		}).String(), nil
	}

	return "", nil
}

func (s *ConsulService) RegisterEntity(
	ctx context.Context,
	node string,
	nodeAddr string,
	service string,
	serviceID string,
	port uint16,
	healthCheckPort *uint16,
) error {
	registration := &api.CatalogRegistration{
		Node:    node,
		Address: nodeAddr,
		Service: &api.AgentService{
			ID:      serviceID,
			Service: service,
			Port:    int(port),
		},
	}

	if healthCheckPort != nil {
		healthURL := (&url.URL{
			Scheme: "http",
			Host: net.JoinHostPort(
				nodeAddr,
				strconv.Itoa(int(*healthCheckPort)),
			),
			Path: "/health",
		}).String()

		registration.Check = &api.AgentCheck{
			Node:      node,
			Name:      "http health check",
			ServiceID: serviceID,
			Status:    api.HealthPassing,
			Definition: api.HealthCheckDefinition{
				HTTP:             healthURL,
				IntervalDuration: 5 * time.Second,
				TimeoutDuration:  3 * time.Second,
			},
		}
	}

	_, err := s.client.Catalog().Register(
		registration,
		(&api.WriteOptions{}).WithContext(ctx),
	)

	if err != nil {
		return fmt.Errorf("register entity: %w", err)
	}

	return nil
}

func (s *ConsulService) DeregisterEntity(
	ctx context.Context,
	node string,
	serviceID string,
) error {
	_, err := s.client.Catalog().Deregister(
		&api.CatalogDeregistration{
			Node:      node,
			ServiceID: serviceID,
		},
		(&api.WriteOptions{}).WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("deregister entity: %w", err)
	}

	return nil
}
