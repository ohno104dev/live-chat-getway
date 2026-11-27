package config

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/go-playground/validator/v10"
	"github.com/spf13/viper"
)

type Config struct {
	Port     string `validate:"required,notblank"`
	WSSecret string `mapstructure:"ws_secret" validate:"required,notblank"`
	Redis    RedisConfig
	Consul   ConsulConfig
	Gateway  GatewayConfig
}

type RedisConfig struct {
	URLs     []string `validate:"required,min=1,dive,hostname_port"`
	Password string   `validate:"required,notblank"`
}

type ConsulConfig struct {
	URL   string `validate:"required,hostname_port"`
	Token string `validate:"required,notblank"`
}

type GatewayConfig struct {
	Address     string `validate:"required,hostname_rfc1123"`
	ServiceName string `mapstructure:"service_name" validate:"required,notblank"`
}

func NewConfig(mode string) (*Config, error) {
	vp := viper.New()
	vp.SetConfigName(mode)
	vp.AddConfigPath(".")
	vp.SetConfigType("toml")

	if err := vp.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("讀取設定檔 [%s.toml] 失敗: %w", mode, err)
	}

	var cfg Config
	if err := vp.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("解析設定檔失敗: %w", err)
	}

	if err := validateConfig(&cfg); err != nil {
		return nil, fmt.Errorf("設定檔驗證失敗: %w", err)
	}

	return &cfg, nil
}

func validateConfig(cfg *Config) error {
	v := validator.New(validator.WithRequiredStructEnabled())

	if err := v.RegisterValidation("notblank", func(fl validator.FieldLevel) bool {
		return strings.TrimSpace(fl.Field().String()) != ""
	}); err != nil {
		return err
	}

	if err := v.RegisterValidation("port", func(fl validator.FieldLevel) bool {
		port, err := strconv.ParseUint(fl.Field().String(), 10, 16)
		return err == nil && port >= 1 && port <= 65535
	}); err != nil {
		return err
	}

	return v.Struct(cfg)
}
