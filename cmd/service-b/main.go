// Service B — consumer and storage.
// Consumes events from Kafka, writes each one synchronously to Postgres, and
// serves the stored records over gRPC (GetEvent / ListEvents).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	"egtpipeline/internal/event"
	"egtpipeline/proto/eventpb"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	grpcAddr := env("GRPC_ADDR", ":50052")
	brokers := strings.Split(env("KAFKA_BROKERS", "localhost:9094"), ",")
	topic := env("KAFKA_TOPIC", "events")
	group := env("KAFKA_GROUP", "event-consumer")
	dbURL := env("DATABASE_URL", "postgres://egt:egt@localhost:5432/egt?sslmode=disable")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("postgres connect: %v", err)
	}
	defer pool.Close()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       topic,
		GroupID:     group,             // consumer group -> Kafka tracks committed offsets
		StartOffset: kafka.FirstOffset, // a brand-new group reads from the beginning, not the latest offset
		ErrorLogger: kafka.LoggerFunc(log.Printf),
	})
	defer reader.Close()

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("grpc listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	eventpb.RegisterEventServiceServer(grpcSrv, &grpcServer{pool: pool})
	hs := health.NewServer()
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(grpcSrv, hs)
	reflection.Register(grpcSrv) // so grpcurl works without the .proto files

	go func() {
		log.Printf("service-b: gRPC listening on %s", grpcAddr)
		if err := grpcSrv.Serve(lis); err != nil {
			log.Fatalf("grpc serve: %v", err)
		}
	}()

	done := make(chan struct{})
	go func() {
		consume(ctx, reader, pool)
		close(done)
	}()

	<-ctx.Done()
	log.Println("service-b: shutting down")
	grpcSrv.GracefulStop()
	<-done // let any in-flight message finish before deferred pool/reader close
}

// consume reads messages one at a time, writes each to Postgres, then commits the
// offset. Per the spec, processing errors are logged and skipped so one bad
// message can't stall the pipeline.
func consume(ctx context.Context, reader *kafka.Reader, pool *pgxpool.Pool) {
	for {
		m, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return // context cancelled -> graceful shutdown
			}
			log.Printf("kafka fetch error: %v", err)
			continue
		}
		if err := insert(ctx, pool, m.Value); err != nil {
			log.Printf("skipping message at offset %d: %v", m.Offset, err)
		}
		// Commit even on failure: combined with the idempotent insert this gives
		// at-least-once delivery while ensuring a poison message can't loop forever.
		if err := reader.CommitMessages(ctx, m); err != nil && ctx.Err() == nil {
			log.Printf("kafka commit error: %v", err)
		}
	}
}

func insert(ctx context.Context, pool *pgxpool.Pool, value []byte) error {
	var e event.Event
	if err := json.Unmarshal(value, &e); err != nil {
		return err
	}
	if err := e.Validate(); err != nil {
		return err
	}
	// Explicit ::uuid / ::jsonb casts so we never depend on driver type inference.
	// ON CONFLICT makes the write idempotent (safe under at-least-once redelivery).
	_, err := pool.Exec(ctx,
		`INSERT INTO events (event_id, event_type, source, payload, occurred_at)
		 VALUES ($1::uuid, $2, $3, $4::jsonb, $5)
		 ON CONFLICT (event_id) DO NOTHING`,
		e.EventID, e.EventType, e.Source, string(e.Payload), e.OccurredAt)
	return err
}

// grpcServer serves stored events from Postgres.
type grpcServer struct {
	eventpb.UnimplementedEventServiceServer
	pool *pgxpool.Pool
}

// event_id::text so we can scan the UUID column straight into a Go string.
const selectCols = `event_id::text, event_type, source, payload, occurred_at, ingested_at`

func (s *grpcServer) GetEvent(ctx context.Context, req *eventpb.GetEventRequest) (*eventpb.Event, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+selectCols+` FROM events WHERE event_id = $1::uuid`, req.GetEventId())
	e, err := scanEvent(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Errorf(codes.NotFound, "event %q not found", req.GetEventId())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "query failed: %v", err)
	}
	return e, nil
}

func (s *grpcServer) ListEvents(ctx context.Context, _ *eventpb.ListEventsRequest) (*eventpb.ListEventsResponse, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+selectCols+` FROM events ORDER BY ingested_at`)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "query failed: %v", err)
	}
	defer rows.Close()

	var events []*eventpb.Event
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "scan failed: %v", err)
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		return nil, status.Errorf(codes.Internal, "rows failed: %v", err)
	}
	return &eventpb.ListEventsResponse{Events: events}, nil
}

// scannable is satisfied by both pgx.Row (QueryRow) and pgx.Rows.
type scannable interface{ Scan(dest ...any) error }

func scanEvent(r scannable) (*eventpb.Event, error) {
	var (
		e                      eventpb.Event
		payload                []byte
		occurredAt, ingestedAt time.Time
	)
	if err := r.Scan(&e.EventId, &e.EventType, &e.Source, &payload, &occurredAt, &ingestedAt); err != nil {
		return nil, err
	}
	e.Payload = string(payload)
	e.OccurredAt = occurredAt.Format(time.RFC3339)
	e.IngestedAt = ingestedAt.Format(time.RFC3339)
	return &e, nil
}
