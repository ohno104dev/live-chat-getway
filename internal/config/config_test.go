package config

import "testing"

func TestValidate(t *testing.T) {
	tests := []struct {
		name   string
		modify func(*Config)
		valid  bool
	}{
		{"valid", func(*Config) {}, true},
		{"invalid port", func(c *Config) { c.Port = "65536" }, false},
		{"zero port", func(c *Config) { c.Port = "0" }, false},
		{"missing secret", func(c *Config) { c.WSSecret = " " }, false},
		{"missing redis", func(c *Config) { c.Redis.URLs = nil }, false},
		{"empty redis address", func(c *Config) { c.Redis.URLs = []string{""} }, false},
		{"incomplete consul", func(c *Config) { c.Consul.URL = "localhost:8500" }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Config{Port: "8080", WSSecret: "secret", Redis: RedisConfig{URLs: []string{"localhost:7000"}}}
			tt.modify(&cfg)
			if err := cfg.Validate(); (err == nil) != tt.valid {
				t.Fatalf("valid=%v, error=%v", tt.valid, err)
			}
		})
	}
}
