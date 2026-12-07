package dbms

import (
	"context"
	"fmt"

	"github.com/sqlrs/engine-local/internal/runtime"
)

// Router dispatches snapshot operations to connector matching
// database engine of the instance image
type Router struct {
	postgres Connector
	mongo    Connector
}

type RouterOption func(*Router)

// WithRouterLogLevel applies the log level selector to every connector.
func WithRouterLogLevel(fn func() string) RouterOption {
	return func(router *Router) {
		if router.postgres != nil {
			if connector, ok := router.postgres.(*PostgresConnector); ok && connector != nil {
				connector.logLevel = fn
			}
		}
		if router.mongo != nil {
			if connector, ok := router.mongo.(*MongoConnector); ok && connector != nil {
				connector.logLevel = fn
			}
		}
	}
}

// NewRouter builds a router with the PostgreSQL and MongoDB connectors
func NewRouter(rt runtime.Runtime, opts ...RouterOption) *Router {
	router := &Router{
		postgres: NewPostgres(rt),
		mongo:    NewMongoConnector(rt),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(router)
		}
	}
	return router
}

func (r *Router) connectorFor(instance runtime.Instance) Connector {
	if r == nil {
		return nil
	}
	if runtime.EngineFromImageID(instance.ImageID) == runtime.EngineMongo {
		return r.mongo
	}
	return r.postgres
}

func (r *Router) PrepareSnapshot(ctx context.Context, instance runtime.Instance) error {
	connector := r.connectorFor(instance)
	if connector == nil {
		return fmt.Errorf("no connector for engine of image %q", instance.ImageID)
	}
	return connector.PrepareSnapshot(ctx, instance)
}

func (r *Router) ResumeSnapshot(ctx context.Context, instance runtime.Instance) error {
	connector := r.connectorFor(instance)
	if connector == nil {
		return fmt.Errorf("no connector for engine of image %q", instance.ImageID)
	}
	return connector.ResumeSnapshot(ctx, instance)
}
