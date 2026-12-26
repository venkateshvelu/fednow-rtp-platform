package observability

import (
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// InitLogger configures slog with JSON output teed to BOTH stdout and ./logs/<service>.log (when writable).
// It returns a cleanup function to close the log file and the active log path (or "" if stdout-only).
func InitLogger(serviceName, levelStr, logDir string) (*slog.Logger, string, func()) {
	lvl := parseLevel(levelStr)
	if logDir == "" {
		logDir = "./logs"
	}

	var writers []io.Writer
	writers = append(writers, os.Stdout)

	var logFile *os.File
	logPath := ""
	if err := os.MkdirAll(logDir, 0o755); err == nil {
		p := filepath.Join(logDir, serviceName+".log")
		if f, err := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
			logFile = f
			logPath = p
			writers = append(writers, f)
		}
	}

	mw := io.MultiWriter(writers...)
	handler := slog.NewJSONHandler(mw, &slog.HandlerOptions{Level: lvl})
	logger := slog.New(handler).With("service", serviceName)
	slog.SetDefault(logger)

	cleanup := func() {
		if logFile != nil {
			_ = logFile.Close()
		}
	}
	return logger, logPath, cleanup
}

func parseLevel(s string) slog.Level {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "DEBUG", "":
		return slog.LevelDebug
	case "WARN", "WARNING":
		return slog.LevelWarn
	case "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// RedactDSN returns host/db safely without exposing user passwords.
func RedactDSN(dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return "postgres://<unparseable>"
	}
	db := strings.TrimPrefix(u.Path, "/")
	if db == "" {
		db = "default"
	}
	return fmt.Sprintf("%s/%s", u.Host, db)
}

// BannerInfo summarizes live service connectivity printed clearly at startup.
type BannerInfo struct {
	Service        string
	Addr           string
	LogLevel       string
	LogFile        string
	StorageMode    string // "POSTGRES" or "IN-MEMORY"
	StorageDetail  string // e.g. "localhost:5432/fednow_rtp" or fallback reason
	RabbitMQStatus string // e.g. "CONNECTED" or "IN-MEMORY FALLBACK (...)"
	TemporalStatus string // e.g. "CONNECTED (localhost:7233)" or "N/A"
	DashboardURL   string
}

// PrintBanner prints an unmistakable startup summary to stdout and slog.
func PrintBanner(b BannerInfo) {
	line := strings.Repeat("=", 72)
	fmt.Println(line)
	fmt.Printf(" SERVICE        : %s\n", b.Service)
	if b.Addr != "" {
		fmt.Printf(" LISTEN ADDR    : %s\n", b.Addr)
	}
	if b.DashboardURL != "" {
		fmt.Printf(" DASHBOARD UI   : %s\n", b.DashboardURL)
	}
	fmt.Printf(" LOG LEVEL      : %s\n", strings.ToUpper(b.LogLevel))
	if b.LogFile != "" {
		fmt.Printf(" LOG FILE       : %s\n", b.LogFile)
	}
	if b.StorageMode == "POSTGRES" {
		fmt.Printf(" STORAGE MODE   : POSTGRES CONNECTED: %s\n", b.StorageDetail)
	} else {
		fmt.Printf(" STORAGE MODE   : IN-MEMORY FALLBACK: %s\n", b.StorageDetail)
	}
	if b.RabbitMQStatus != "" {
		fmt.Printf(" RABBITMQ       : %s\n", b.RabbitMQStatus)
	}
	if b.TemporalStatus != "" {
		fmt.Printf(" TEMPORAL       : %s\n", b.TemporalStatus)
	}
	fmt.Println(line)
}
