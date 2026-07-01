package logx

import "log/slog"

func Setup(debug bool) {
	if debug {
		slog.SetLogLoggerLevel(slog.LevelDebug)
	}
}

func Node(id string) *slog.Logger {
	return slog.With("node", id)
}
