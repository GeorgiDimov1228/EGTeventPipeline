// Package grpcutil builds the gRPC server both services expose: the standard health
// check (status SERVING) plus reflection, wired identically so the two present the
// same operational surface.
package grpcutil

import (
	"errors"
	"log"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

// NewServer returns a gRPC server with the health check (SERVING) and reflection
// already registered. Callers register any service-specific handlers before serving.
func NewServer() *grpc.Server {
	srv := grpc.NewServer()
	hs := health.NewServer()
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, hs)
	reflection.Register(srv) // so grpcurl works without the .proto files
	return srv
}

// Serve binds addr and serves srv in a background goroutine. It returns an error only
// when the initial bind fails, so the caller can fail fast before starting its other
// servers. After startup a graceful stop makes srv.Serve return grpc.ErrServerStopped
// — including the race where the stop beats Serve — which is expected and ignored; any
// other serve error is fatal.
func Serve(name, addr string, srv *grpc.Server) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	go func() {
		log.Printf("%s: gRPC listening on %s", name, addr)
		if err := srv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Fatalf("%s: grpc serve: %v", name, err)
		}
	}()
	return nil
}
