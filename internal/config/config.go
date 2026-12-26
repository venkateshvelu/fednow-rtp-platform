package config

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds environment-driven configuration for all platform services.
type Config struct {
	ChannelAPIAddr     string
	EnrichmentAPIAddr  string
	ScreeningAPIAddr   string
	LedgerAPIAddr      string
	NetworkGatewayAddr string

	EnrichmentAPIURL   string
	ScreeningAPIURL    string
	LedgerAPIURL       string
	NetworkGatewayURL  string
	ChannelCallbackURL string

	UseInMemoryStore  bool
	RequirePostgres   bool
	PostgresDSN       string
	UseInMemoryBroker bool
	RabbitMQURL       string

	TemporalAddress   string
	TemporalNamespace string
	TemporalTaskQueue string

	LogLevel string
	LogDir   string

	// BR-025 / US-032: Tiered transaction & daily limits (USD)
	NetworkCapUSD          float64
	ConsumerTxLimitUSD     float64
	ConsumerDailyLimitUSD  float64
	SMBTxLimitUSD          float64
	SMBDailyLimitUSD       float64
	CorporateTxLimitUSD    float64
	CorporateDailyLimitUSD float64

	// SLA / timeout settings
	GatewayTimeout    time.Duration
	ScreeningTimeout  time.Duration
	IdempotencyTTL    time.Duration
	HeartbeatInterval time.Duration
}

// Load reads an optional .env file (without overriding existing env vars) and returns Config.
func Load() Config {
	loadDotEnv(".env")
	return Config{
		ChannelAPIAddr:     getEnv("CHANNEL_API_ADDR", ":8080"),
		EnrichmentAPIAddr:  getEnv("ENRICHMENT_API_ADDR", ":8081"),
		ScreeningAPIAddr:   getEnv("SCREENING_API_ADDR", ":8082"),
		LedgerAPIAddr:      getEnv("LEDGER_API_ADDR", ":8083"),
		NetworkGatewayAddr: getEnv("NETWORK_GATEWAY_ADDR", ":8084"),

		EnrichmentAPIURL:   getEnv("ENRICHMENT_API_URL", "http://localhost:8081"),
		ScreeningAPIURL:    getEnv("SCREENING_API_URL", "http://localhost:8082"),
		LedgerAPIURL:       getEnv("LEDGER_API_URL", "http://localhost:8083"),
		NetworkGatewayURL:  getEnv("NETWORK_GATEWAY_URL", "http://localhost:8084"),
		ChannelCallbackURL: getEnv("CHANNEL_CALLBACK_URL", "http://localhost:8080/api/v1/callbacks/pacs002"),

		// Default to attempting Postgres first so local Docker Compose works out of the box.
		// Set REQUIRE_POSTGRES=true to fail fast instead of falling back to in-memory storage.
		UseInMemoryStore:  getBool("USE_IN_MEMORY_STORE", false),
		RequirePostgres:   getBool("REQUIRE_POSTGRES", false),
		PostgresDSN:       getEnv("POSTGRES_DSN", "postgres://payments:payments@localhost:5432/fednow_rtp?sslmode=disable"),
		UseInMemoryBroker: getBool("USE_IN_MEMORY_BROKER", false),
		RabbitMQURL:       getEnv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"),

		TemporalAddress:   getEnv("TEMPORAL_ADDRESS", "localhost:7233"),
		TemporalNamespace: getEnv("TEMPORAL_NAMESPACE", "default"),
		TemporalTaskQueue: getEnv("TEMPORAL_TASK_QUEUE", "FEDNOW_RTP_TASK_QUEUE"),

		LogLevel: getEnv("LOG_LEVEL", "debug"),
		LogDir:   getEnv("LOG_DIR", "./logs"),

		NetworkCapUSD:          getFloat("NETWORK_CAP_USD", 10_000_000.00),
		ConsumerTxLimitUSD:     getFloat("CONSUMER_TX_LIMIT_USD", 25_000.00),
		ConsumerDailyLimitUSD:  getFloat("CONSUMER_DAILY_LIMIT_USD", 50_000.00),
		SMBTxLimitUSD:          getFloat("SMB_TX_LIMIT_USD", 250_000.00),
		SMBDailyLimitUSD:       getFloat("SMB_DAILY_LIMIT_USD", 500_000.00),
		CorporateTxLimitUSD:    getFloat("CORPORATE_TX_LIMIT_USD", 10_000_000.00),
		CorporateDailyLimitUSD: getFloat("CORPORATE_DAILY_LIMIT_USD", 25_000_000.00),

		GatewayTimeout:    15 * time.Second,
		ScreeningTimeout:  500 * time.Millisecond,
		IdempotencyTTL:    7 * 24 * time.Hour,
		HeartbeatInterval: 30 * time.Second,
	}
}

func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.Trim(strings.TrimSpace(v), `"'`)
		if _, exists := os.LookupEnv(k); !exists {
			_ = os.Setenv(k, v)
		}
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getBool(key string, fallback bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func getFloat(key string, fallback float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback
	}
	return f
}
