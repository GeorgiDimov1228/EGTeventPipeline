// Service A — ingestion API.
// Accepts events over HTTP, validates them, and produces them to Kafka
// asynchronously. Also runs a gRPC server exposing the standard health check.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"egtpipeline/internal/event"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	httpAddr := env("HTTP_ADDR", ":8080")
	grpcAddr := env("GRPC_ADDR", ":50051")
	brokers := strings.Split(env("KAFKA_BROKERS", "localhost:9094"), ",")
	topic := env("KAFKA_TOPIC", "events")

	// Async producer: WriteMessages copies the message into an internal buffer and
	// returns immediately; delivery happens in the background and errors arrive on
	// the Completion callback. This is what lets the HTTP handler reply 202 fast.
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{}, // hash(key) -> partition, keeps one source ordered
		Async:                  true,
		AllowAutoTopicCreation: true,
		Completion: func(_ []kafka.Message, err error) {
			if err != nil {
				log.Printf("kafka async delivery error: %v", err)
			}
		},
	}
	defer writer.Close()

	mux := http.NewServeMux()
	mux.Handle("POST /events", handleEvents(writer))
	httpSrv := &http.Server{Addr: httpAddr, Handler: mux}

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("grpc listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	hs := health.NewServer()
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(grpcSrv, hs)
	reflection.Register(grpcSrv) // so grpcurl works without the .proto files

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("service-a: HTTP listening on %s", httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http serve: %v", err)
		}
	}()
	go func() {
		log.Printf("service-a: gRPC listening on %s", grpcAddr)
		if err := grpcSrv.Serve(lis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("service-a: shutting down")
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx) // stop accepting, drain in-flight requests
	grpcSrv.GracefulStop()
}

// publisher is the subset of *kafka.Writer's API the ingest handler needs, so the
// handler can be unit-tested with a fake instead of a live Kafka broker.
type publisher interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

// handleEvents decodes and validates the request body; on success it publishes the
// event to Kafka and returns 202, otherwise 400 with the validation reason.
func handleEvents(pub publisher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var e event.Event
		if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := e.Validate(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		value, _ := json.Marshal(e) // re-marshal the validated event onto the wire
		if err := pub.WriteMessages(r.Context(), kafka.Message{Key: []byte(e.Source), Value: value}); err != nil {
			http.Error(w, "could not enqueue event", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}
}
