package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/joho/godotenv"
)

// Config holds all application configuration loaded from environment variables.
type Config struct {
	// Database
	DBDSN string

	// Elasticsearch
	ESAddr string

	// Kafka
	KafkaBrokers []string
	KafkaGroupID string
	KafkaTopic   string

	// HTTP
	HTTPPort string
}

// Load reads configuration from a .env file (if present) and environment variables.
// Environment variables take precedence over .env file values.
func Load() (*Config, error) {
	cfg := loadCommon()

	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("config validation: %w", err)
	}

	return cfg, nil
}

// LoadWorker loads configuration required for the worker process.
func LoadWorker() (*Config, error) {
	cfg := loadCommon()

	if err := cfg.validateWorker(); err != nil {
		return nil, fmt.Errorf("worker config validation: %w", err)
	}

	return cfg, nil
}

func loadCommon() *Config {
	// Load .env file if it exists; ignore error if missing.
	_ = godotenv.Load()

	cfg := &Config{
		DBDSN:        os.Getenv("DB_DSN"),
		ESAddr:       os.Getenv("ES_ADDR"),
		KafkaGroupID: os.Getenv("KAFKA_GROUP_ID"),
		KafkaTopic:   os.Getenv("KAFKA_TOPIC"),
		HTTPPort:     os.Getenv("HTTP_PORT"),
	}

	// Parse KAFKA_BROKERS as comma-separated list.
	if brokers := os.Getenv("KAFKA_BROKERS"); brokers != "" {
		cfg.KafkaBrokers = strings.Split(brokers, ",")
	}

	return cfg
}

func (c *Config) validate() error {
	if c.DBDSN == "" {
		return fmt.Errorf("DB_DSN is required")
	}
	if c.ESAddr == "" {
		return fmt.Errorf("ES_ADDR is required")
	}
	if c.HTTPPort == "" {
		c.HTTPPort = "8080"
	}
	return nil
}

func (c *Config) validateWorker() error {
	if c.DBDSN == "" {
		return fmt.Errorf("DB_DSN is required")
	}
	if c.ESAddr == "" {
		return fmt.Errorf("ES_ADDR is required")
	}
	if len(c.KafkaBrokers) == 0 {
		return fmt.Errorf("KAFKA_BROKERS is required")
	}
	if c.KafkaGroupID == "" {
		return fmt.Errorf("KAFKA_GROUP_ID is required")
	}
	if c.KafkaTopic == "" {
		return fmt.Errorf("KAFKA_TOPIC is required")
	}
	return nil
}
