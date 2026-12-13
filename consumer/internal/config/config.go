package config

import (
	"log"
	"time"

	"github.com/ilyakaznacheev/cleanenv"
)

type HTTPConfig struct {
	Address string        `yaml:"address" env:"API_ADDRESS" env-default:"localhost:80"`
	Timeout time.Duration `yaml:"timeout" env:"API_TIMEOUT" env-default:"5s"`
}

type Config struct {
	PublicKeyBufferSize     int        `yaml:"public_key_buffer_size" env-default:"10"`
	SignedMessageBufferSize int        `yaml:"signed_message_buffer_size" env-default:"10"`
	WorkersCount            int        `yaml:"workers_count" env-default:"5"`
	DBAddress               string     `yaml:"db_address" env:"DB_ADDRESS" env-default:"localhost:82"`
	LogLevel                string     `yaml:"log_level" env:"LOG_LEVEL" env-default:"DEBUG"`
	HTTPConfig              HTTPConfig `yaml:"api_server"`
	MessageBrokerSeeds      []string   `yaml:"message_broker_seeds"`
	LogFile                 string     `yaml:"log_file" env:"LOG_FILE"`
}

func MustLoad(configPath string) Config {
	var cfg Config
	if err := cleanenv.ReadConfig(configPath, &cfg); err != nil {
		log.Fatalf("cannot read config %q: %s", configPath, err)
	}
	return cfg
}
