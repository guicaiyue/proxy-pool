package main

import (
	"context"
	"log/slog"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/probe"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

// newRelayProbeFactory builds one outbound-only runtime per measurement batch.
// It has no listener manager, event bus, store, or reference to the serving
// runtime. BuildSpec resolves DNS and compiles the in-memory paths without the
// store's limit on the number of published paths per landing.
func newRelayProbeFactory(builder runtime.EngineBuilder, logger *slog.Logger) app.RelayProbeFactory {
	return func(ctx context.Context, input app.EngineInput) (app.Prober, func(), error) {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		mgr := runtime.NewManager(builder, runtime.Options{})
		closeRuntime := func() {
			if err := mgr.Close(); err != nil {
				logger.Warn("close relay probe runtime", "error", err)
			}
		}
		stop := context.AfterFunc(ctx, closeRuntime)
		cleanup := func() {
			stop()
			closeRuntime()
		}

		spec, err := mgr.BuildSpec(input)
		if err == nil && ctx.Err() == nil {
			_, err = mgr.Apply(ctx, spec)
		}
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		return &probe.Prober{Dialers: &probe.RuntimeDialers{Nodes: mgr, Tags: mgr}}, cleanup, nil
	}
}
