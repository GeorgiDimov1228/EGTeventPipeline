// Service A — ingestion API.
// Accepts events over HTTP, validates them, and produces them to Kafka
// asynchronously. Also runs a gRPC server exposing the standard health check.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"egtpipeline/internal/config"
	"egtpipeline/internal/event"
	"egtpipeline/internal/grpcutil"
)

func main() {
	httpAddr := config.Env("HTTP_ADDR", ":8080")
	grpcAddr := config.Env("GRPC_ADDR", ":50051")
	brokers := config.Brokers()
	topic := config.Topic()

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
	httpSrv := &http.Server{
		Addr:              httpAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,  // cap slow header sends
		ReadTimeout:       10 * time.Second, // cap slow/half-open bodies (io.ReadAll waits for EOF)
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	grpcSrv := grpcutil.NewServer()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := grpcutil.Serve("service-a", grpcAddr, grpcSrv); err != nil {
		log.Fatalf("grpc listen: %v", err)
	}
	go func() {
		log.Printf("service-a: HTTP listening on %s", httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http serve: %v", err)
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

// maxBodyBytes caps the ingest request body: events are small JSON, and io.ReadAll
// would otherwise buffer an unbounded body into memory before validation runs.
const maxBodyBytes = 1 << 20 // 1 MiB

// handleEvents decodes and validates the request body; on success it publishes the
// event to Kafka and returns 202, otherwise 400 with the validation reason.
func handleEvents(pub publisher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "could not read request body", http.StatusBadRequest)
			return
		}
		var e event.Event
		if err := json.Unmarshal(body, &e); err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := e.Validate(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// Forward the original validated bytes as-is — the consumer re-parses into the
		// same struct, so a re-encode here would only burn CPU to reproduce them.
		if err := pub.WriteMessages(r.Context(), kafka.Message{Key: []byte(e.Source), Value: body}); err != nil {
			http.Error(w, "could not enqueue event", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}
}
