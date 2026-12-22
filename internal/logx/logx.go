package logx

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/Sn0wo2/caelum"
	"github.com/veynu/nodus"
	"github.com/veynu/nodus/lifecycle"
	"tailscale.com/types/logger"
)

type Options struct {
	Level  string
	Format string
	File   string
}

var slogLevels = map[caelum.Level]slog.Level{
	caelum.LevelError: slog.LevelError,
	caelum.LevelWarn:  slog.LevelWarn,
	caelum.LevelDebug: slog.LevelDebug,
	caelum.LevelTrace: slog.LevelDebug,
}

func (o Options) Enable(app *nodus.Context) error {
	level := strings.ToLower(cmp.Or(o.Level, "info"))
	format := caelum.Format(strings.ToLower(cmp.Or(o.Format, "compact")))

	cfg := caelum.DefaultConfig()
	cfg.Filter = level
	cfg.CallerSkip = 2
	cfg.Writers = []caelum.Writer{{Format: format, Target: caelum.WriterTargetStderr}}

	if o.File != "" {
		cfg.Writers = append(cfg.Writers, caelum.Writer{
			Format: caelum.FormatJSON,
			Target: caelum.WriterTargetFile,
			File:   &caelum.FileConfig{Path: o.File, Rotation: caelum.RotationNone},
		})
	}

	if _, err := caelum.Init(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "logx: caelum unavailable, falling back to slog: %v\n", err)
		slog.SetLogLoggerLevel(slogLevels[caelum.Level(level)])

		return nil
	}

	if _, err := app.Register(lifecycle.CloseFunc(caelum.Close)); err != nil {
		return errors.Join(err, caelum.Close())
	}

	return nil
}

func Debug(msg string, fields ...caelum.Field) { log(caelum.LevelDebug, msg, fields) }
func Info(msg string, fields ...caelum.Field)  { log(caelum.LevelInfo, msg, fields) }
func Warn(msg string, fields ...caelum.Field)  { log(caelum.LevelWarn, msg, fields) }
func Error(msg string, fields ...caelum.Field) { log(caelum.LevelError, msg, fields) }

func Logf(prefix string, level caelum.Level) logger.Logf {
	return func(format string, args ...any) {
		log(level, prefix+fmt.Sprintf(format, args...), nil)
	}
}

func log(level caelum.Level, msg string, fields []caelum.Field) {
	if err := caelum.Log(level, msg, fields...); !errors.Is(err, caelum.ErrNoDefault) {
		return
	}

	attrs := make([]slog.Attr, len(fields))
	for i, f := range fields {
		attrs[i] = slog.Any(f.Key, f.Value)
	}

	slog.LogAttrs(context.Background(), slogLevels[level], msg, attrs...)
}
