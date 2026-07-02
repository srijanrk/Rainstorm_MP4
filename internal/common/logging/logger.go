package logging

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var (
	// Global logger instance
	logger *zap.Logger
)

// LogLevel represents the available log levels
type LogLevel string

const (
	DebugLevel LogLevel = "debug"
	InfoLevel  LogLevel = "info"
	WarnLevel  LogLevel = "warn"
	ErrorLevel LogLevel = "error"
)

// ANSI color codes
const (
	ColorReset   = "\033[0m"
	ColorGray    = "\033[90m"
	ColorCyan    = "\033[36m"
	ColorGreen   = "\033[32m"
	ColorBlue    = "\033[34m"
	ColorYellow  = "\033[33m"
	ColorRed     = "\033[31m"
	ColorMagenta = "\033[35m"
	ColorBold    = "\033[1m"
)

// Color-coded log level encoder
type colorLevelEncoder struct{}

func (ce colorLevelEncoder) EncodeLevel(l zapcore.Level, enc zapcore.PrimitiveArrayEncoder) {
	var color string
	var levelStr string

	switch l {
	case zapcore.DebugLevel:
		color = ColorCyan
		levelStr = "DEBUG"
	case zapcore.InfoLevel:
		color = ColorGreen
		levelStr = "INFO"
	case zapcore.WarnLevel:
		color = ColorYellow
		levelStr = "WARN"
	case zapcore.ErrorLevel:
		color = ColorRed
		levelStr = "ERROR"
	case zapcore.DPanicLevel:
		color = ColorMagenta
		levelStr = "DPANIC"
	case zapcore.PanicLevel:
		color = ColorMagenta
		levelStr = "PANIC"
	case zapcore.FatalLevel:
		color = ColorMagenta
		levelStr = "FATAL"
	default:
		color = ColorReset
		levelStr = l.String()
	}

	// Add bold formatting for better visibility
	enc.AppendString(fmt.Sprintf("%s%s%s%s", ColorBold, color, levelStr, ColorReset))
}

// Custom encoder config that includes color coding
func newColorfulEncoderConfig() zapcore.EncoderConfig {
	return zapcore.EncoderConfig{
		TimeKey:        "ts",
		LevelKey:       "level",
		NameKey:        "logger",
		FunctionKey:    zapcore.OmitKey,
		MessageKey:     "msg",
		StacktraceKey:  "stacktrace",
		LineEnding:     zapcore.DefaultLineEnding,
		EncodeLevel:    colorLevelEncoder{}.EncodeLevel,
		EncodeTime:     zapcore.ISO8601TimeEncoder,
		EncodeDuration: zapcore.SecondsDurationEncoder,
		EncodeCaller:   zapcore.ShortCallerEncoder,
	}
}

// InitLogger initializes the global logger with the specified level and color coding
func InitLogger(level LogLevel, development bool) error {
	// Parse log level
	var zapLevel zapcore.Level
	switch strings.ToLower(string(level)) {
	case "debug":
		zapLevel = zapcore.DebugLevel
	case "info":
		zapLevel = zapcore.InfoLevel
	case "warn":
		zapLevel = zapcore.WarnLevel
	case "error":
		zapLevel = zapcore.ErrorLevel
	default:
		zapLevel = zapcore.InfoLevel
	}

	// Create console encoder with color coding
	encoder := zapcore.NewConsoleEncoder(newColorfulEncoderConfig())

	// Create core with the specified level and color encoder
	core := zapcore.NewCore(
		encoder,
		zapcore.AddSync(os.Stdout),
		zapLevel,
	)

	// Create logger with development settings but custom core
	logger = zap.New(core, zap.AddCaller(), zap.AddCallerSkip(1))

	// Set the global logger
	zap.ReplaceGlobals(logger)

	return nil
}

// GetLogger returns the global logger instance
func GetLogger() *zap.Logger {
	if logger == nil {
		// Fallback to a basic logger if not initialized
		logger, _ = zap.NewDevelopment()
		zap.ReplaceGlobals(logger)
	}
	return logger
}

// GetLoggerWithComponent returns a logger with component field added
func GetLoggerWithComponent(component string) *zap.Logger {
	return GetLogger().With(zap.String("component", component))
}

// GetLoggerWithTask returns a logger with task_id field added
func GetLoggerWithTask(taskID string) *zap.Logger {
	return GetLogger().With(zap.String("task_id", taskID))
}

// GetLoggerWithWorker returns a logger with worker_id field added
func GetLoggerWithWorker(workerID string) *zap.Logger {
	return GetLogger().With(zap.String("worker_id", workerID))
}

// GetLoggerWithFields returns a logger with custom fields added
func GetLoggerWithFields(fields ...zap.Field) *zap.Logger {
	return GetLogger().With(fields...)
}

// Sync flushes any buffered log entries
func Sync() error {
	if logger != nil {
		return logger.Sync()
	}
	return nil
}

// Command line flag for log level
var logLevel = flag.String("log-level", "info", "Log level (debug, info, warn, error)")

// GetLogLevelFromFlag returns the log level from command line flag
func GetLogLevelFromFlag() LogLevel {
	return LogLevel(*logLevel)
}

// InitFromFlags initializes logger from command line flags
func InitFromFlags() error {
	level := GetLogLevelFromFlag()
	return InitLogger(level, true) // Always use development mode with color coding
}

// Helper functions for common logging patterns
func Info(msg string, fields ...zap.Field) {
	GetLogger().Info(msg, fields...)
}

func Debug(msg string, fields ...zap.Field) {
	GetLogger().Debug(msg, fields...)
}

func Warn(msg string, fields ...zap.Field) {
	GetLogger().Warn(msg, fields...)
}

func Error(msg string, fields ...zap.Field) {
	GetLogger().Error(msg, fields...)
}

func Fatal(msg string, fields ...zap.Field) {
	GetLogger().Fatal(msg, fields...)
}
