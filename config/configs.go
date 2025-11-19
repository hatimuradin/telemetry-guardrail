package config

import (
	"log"
	"os"
	"strings"
	"sync"

	"github.com/joho/godotenv"
)

type Config struct {
	Env               string
	KafkaBrokers      []string // changed from string to slice
	KafkaTopicEvents  string
	KafkaTopicCommand string
	PostgresDSN       string
	RedisAddr         string
	APIKey            string
	APIPort           string
}

var (
	cfg  *Config
	once sync.Once
)

// Load reads .env into a map, then overrides with OS env vars.
func Load() *Config {
	once.Do(func() {
		envMap := make(map[string]string)

		// Load .env file
		if values, err := godotenv.Read(".env"); err == nil {
			envMap = values
		} else {
			log.Printf("warning: could not read .env file: %v", err)
		}

		// Helper to get key from OS env or fallback to .env value
		get := func(key string) string {
			if val, ok := os.LookupEnv(key); ok && val != "" {
				return val
			}
			if val, ok := envMap[key]; ok && val != "" {
				return val
			}
			log.Fatalf("missing required configuration key: %s", key)
			return ""
		}

		// Build config struct
		cfg = &Config{
			Env:               get("ENV"),
			KafkaBrokers:      strings.Split(get("KAFKA_BROKERS"), ","), // split comma-separated list
			KafkaTopicEvents:  get("KAFKA_TOPIC_EVENTS"),
			KafkaTopicCommand: get("KAFKA_TOPIC_COMMAND"),
			PostgresDSN:       get("POSTGRES_DSN"),
			RedisAddr:         get("REDIS_ADDR"),
			APIKey:            get("API_KEY"),
			APIPort:           get("API_PORT"),
		}
	})

	return cfg
}
