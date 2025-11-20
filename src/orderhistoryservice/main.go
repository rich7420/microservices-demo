// Copyright 2024 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"time"

	_ "github.com/lib/pq"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/GoogleCloudPlatform/microservices-demo/src/orderhistoryservice/genproto"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	listenPort = "50052"
)

var log *logrus.Logger

func init() {
	log = logrus.New()
	log.Level = logrus.DebugLevel
	log.Formatter = &logrus.JSONFormatter{
		FieldMap: logrus.FieldMap{
			logrus.FieldKeyTime:  "timestamp",
			logrus.FieldKeyLevel: "severity",
			logrus.FieldKeyMsg:   "message",
		},
		TimestampFormat: time.RFC3339Nano,
	}
	log.Out = os.Stdout
}

type orderHistoryService struct {
	pb.UnimplementedOrderHistoryServiceServer
	db                    *sql.DB
	productCatalogSvcAddr string
	productCatalogSvcConn *grpc.ClientConn
}

func main() {
	ctx := context.Background()
	if os.Getenv("ENABLE_TRACING") == "1" {
		log.Info("Tracing enabled.")
		initTracing()
	} else {
		log.Info("Tracing disabled.")
	}

	port := listenPort
	if os.Getenv("PORT") != "" {
		port = os.Getenv("PORT")
	}

	// Connect to product catalog service
	productCatalogAddr := os.Getenv("PRODUCT_CATALOG_SERVICE_ADDR")
	if productCatalogAddr == "" {
		productCatalogAddr = "productcatalogservice:3550"
	}
	var productCatalogConn *grpc.ClientConn
	if productCatalogAddr != "" {
		ctxConn, cancel := context.WithTimeout(ctx, time.Second*3)
		var err error
		productCatalogConn, err = grpc.DialContext(ctxConn, productCatalogAddr,
			grpc.WithInsecure(),
			grpc.WithUnaryInterceptor(otelgrpc.UnaryClientInterceptor()),
			grpc.WithStreamInterceptor(otelgrpc.StreamClientInterceptor()))
		cancel()
		if err != nil {
			log.Warnf("Failed to connect to product catalog service: %v (will continue without product details)", err)
			productCatalogConn = nil
		} else {
			log.Info("Connected to product catalog service")
		}
	}

	// Connect to PostgreSQL
	dbHost := os.Getenv("POSTGRES_HOST")
	if dbHost == "" {
		dbHost = "postgres-orderhistory"
	}
	dbPort := os.Getenv("POSTGRES_PORT")
	if dbPort == "" {
		dbPort = "5432"
	}
	dbUser := os.Getenv("POSTGRES_USER")
	if dbUser == "" {
		dbUser = "orderhistory"
	}
	dbPassword := os.Getenv("POSTGRES_PASSWORD")
	if dbPassword == "" {
		dbPassword = "orderhistory"
	}
	dbName := os.Getenv("POSTGRES_DB")
	if dbName == "" {
		dbName = "orderhistory"
	}

	dsn := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		dbHost, dbPort, dbUser, dbPassword, dbName)

	var err error
	var db *sql.DB
	maxRetries := 10
	for i := 0; i < maxRetries; i++ {
		db, err = sql.Open("postgres", dsn)
		if err != nil {
			log.Warnf("Failed to open database connection (attempt %d/%d): %v", i+1, maxRetries, err)
			time.Sleep(time.Second * 2)
			continue
		}
		err = db.Ping()
		if err == nil {
			break
		}
		log.Warnf("Failed to ping database (attempt %d/%d): %v", i+1, maxRetries, err)
		time.Sleep(time.Second * 2)
	}
	if err != nil {
		log.Fatalf("Failed to connect to database after %d attempts: %v", maxRetries, err)
	}
	defer db.Close()

	// Initialize database schema
	if err := initDB(db); err != nil {
		log.Fatalf("Failed to initialize database: %v", err)
	}

	svc := &orderHistoryService{
		db:                    db,
		productCatalogSvcAddr: productCatalogAddr,
		productCatalogSvcConn: productCatalogConn,
	}

	lis, err := net.Listen("tcp", fmt.Sprintf(":%s", port))
	if err != nil {
		log.Fatal(err)
	}

	var srv *grpc.Server

	// Propagate trace context always
	otel.SetTextMapPropagator(
		propagation.NewCompositeTextMapPropagator(
			propagation.TraceContext{}, propagation.Baggage{}))
	srv = grpc.NewServer(
		grpc.UnaryInterceptor(otelgrpc.UnaryServerInterceptor()),
		grpc.StreamInterceptor(otelgrpc.StreamServerInterceptor()),
	)

	pb.RegisterOrderHistoryServiceServer(srv, svc)
	healthpb.RegisterHealthServer(srv, svc)
	log.Infof("starting to listen on tcp: %q", lis.Addr().String())
	err = srv.Serve(lis)
	log.Fatal(err)
}

func initTracing() {
	var (
		collectorAddr string
		collectorConn *grpc.ClientConn
	)

	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, time.Second*3)
	defer cancel()

	mustMapEnv(&collectorAddr, "COLLECTOR_SERVICE_ADDR")
	ctxConn, cancelConn := context.WithTimeout(ctx, time.Second*3)
	defer cancelConn()
	var err error
	collectorConn, err = grpc.DialContext(ctxConn, collectorAddr,
		grpc.WithInsecure(),
		grpc.WithUnaryInterceptor(otelgrpc.UnaryClientInterceptor()),
		grpc.WithStreamInterceptor(otelgrpc.StreamClientInterceptor()))
	if err != nil {
		panic(errors.Wrapf(err, "grpc: failed to connect %s", collectorAddr))
	}

	exporter, err := otlptracegrpc.New(
		ctx,
		otlptracegrpc.WithGRPCConn(collectorConn))
	if err != nil {
		log.Warnf("warn: Failed to create trace exporter: %v", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithSampler(sdktrace.AlwaysSample()))
	otel.SetTracerProvider(tp)
}

func mustMapEnv(target *string, envKey string) {
	v := os.Getenv(envKey)
	if v == "" {
		panic(fmt.Sprintf("environment variable %q not set", envKey))
	}
	*target = v
}

func initDB(db *sql.DB) error {
	createTableSQL := `
	CREATE TABLE IF NOT EXISTS orders (
		id SERIAL PRIMARY KEY,
		order_id VARCHAR(255) NOT NULL UNIQUE,
		user_id VARCHAR(255) NOT NULL,
		created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
		shipping_tracking_id VARCHAR(255),
		total_units BIGINT NOT NULL,
		total_nanos INTEGER NOT NULL,
		currency_code VARCHAR(10) NOT NULL
	);

	CREATE TABLE IF NOT EXISTS order_items (
		id SERIAL PRIMARY KEY,
		order_id VARCHAR(255) NOT NULL,
		product_id VARCHAR(255) NOT NULL,
		product_name VARCHAR(255) NOT NULL,
		product_picture TEXT,
		quantity INTEGER NOT NULL,
		price_units BIGINT NOT NULL,
		price_nanos INTEGER NOT NULL,
		currency_code VARCHAR(10) NOT NULL,
		FOREIGN KEY (order_id) REFERENCES orders(order_id) ON DELETE CASCADE
	);

	CREATE INDEX IF NOT EXISTS idx_orders_user_id ON orders(user_id);
	CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders(created_at DESC);
	CREATE INDEX IF NOT EXISTS idx_order_items_order_id ON order_items(order_id);
	`

	_, err := db.Exec(createTableSQL)
	return err
}

func (s *orderHistoryService) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

func (s *orderHistoryService) Watch(req *healthpb.HealthCheckRequest, ws healthpb.Health_WatchServer) error {
	return status.Errorf(codes.Unimplemented, "health check via Watch not implemented")
}

func (s *orderHistoryService) SaveOrder(ctx context.Context, req *pb.SaveOrderRequest) (*pb.Empty, error) {
	log.Infof("[SaveOrder] user_id=%q order_id=%q", req.UserId, req.Order.GetOrderId())

	tx, err := s.db.Begin()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to begin transaction: %v", err)
	}
	defer tx.Rollback()

	// Calculate total
	totalUnits := int64(0)
	totalNanos := int32(0)
	for _, item := range req.Order.GetItems() {
		itemTotal := item.GetCost().GetUnits()*int64(item.GetItem().GetQuantity()) +
			int64(item.GetCost().GetNanos())*int64(item.GetItem().GetQuantity())/1000000000
		totalUnits += itemTotal
		totalNanos += item.GetCost().GetNanos() * item.GetItem().GetQuantity()
	}
	// Add shipping cost
	if req.Order.GetShippingCost() != nil {
		totalUnits += req.Order.GetShippingCost().GetUnits()
		totalNanos += req.Order.GetShippingCost().GetNanos()
	}

	// Insert order
	_, err = tx.Exec(`
		INSERT INTO orders (order_id, user_id, shipping_tracking_id, total_units, total_nanos, currency_code)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (order_id) DO NOTHING
	`, req.Order.GetOrderId(), req.UserId, req.Order.GetShippingTrackingId(),
		totalUnits, totalNanos, req.Order.GetShippingCost().GetCurrencyCode())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to insert order: %v", err)
	}

	// Insert order items
	for _, item := range req.Order.GetItems() {
		// Get product details from product catalog
		productName := item.GetItem().GetProductId()
		productPicture := ""
		if s.productCatalogSvcConn != nil {
			product, err := pb.NewProductCatalogServiceClient(s.productCatalogSvcConn).GetProduct(ctx, &pb.GetProductRequest{
				Id: item.GetItem().GetProductId(),
			})
			if err == nil {
				productName = product.GetName()
				productPicture = product.GetPicture()
			}
		}

		_, err = tx.Exec(`
			INSERT INTO order_items (order_id, product_id, product_name, product_picture, quantity, price_units, price_nanos, currency_code)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		`, req.Order.GetOrderId(), item.GetItem().GetProductId(), productName, productPicture,
			item.GetItem().GetQuantity(), item.GetCost().GetUnits(), item.GetCost().GetNanos(),
			item.GetCost().GetCurrencyCode())
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to insert order item: %v", err)
		}
	}

	if err = tx.Commit(); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to commit transaction: %v", err)
	}

	log.Infof("Order saved successfully: order_id=%q", req.Order.GetOrderId())
	return &pb.Empty{}, nil
}

func (s *orderHistoryService) GetOrderHistory(ctx context.Context, req *pb.GetOrderHistoryRequest) (*pb.GetOrderHistoryResponse, error) {
	log.Infof("[GetOrderHistory] user_id=%q", req.UserId)

	rows, err := s.db.Query(`
		SELECT o.order_id, o.created_at, o.shipping_tracking_id, o.total_units, o.total_nanos, o.currency_code
		FROM orders o
		WHERE o.user_id = $1
		ORDER BY o.created_at DESC
	`, req.UserId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to query orders: %v", err)
	}
	defer rows.Close()

	var orders []*pb.OrderHistoryEntry
	for rows.Next() {
		var orderID, createdAt, trackingID, currencyCode string
		var totalUnits int64
		var totalNanos int32

		if err := rows.Scan(&orderID, &createdAt, &trackingID, &totalUnits, &totalNanos, &currencyCode); err != nil {
			return nil, status.Errorf(codes.Internal, "failed to scan order: %v", err)
		}

		// Get order items
		itemRows, err := s.db.Query(`
			SELECT product_id, product_name, product_picture, quantity, price_units, price_nanos, currency_code
			FROM order_items
			WHERE order_id = $1
			ORDER BY id
		`, orderID)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to query order items: %v", err)
		}

		var items []*pb.OrderHistoryItem
		for itemRows.Next() {
			var productID, productName, productPicture, itemCurrencyCode string
			var quantity int32
			var priceUnits int64
			var priceNanos int32

			if err := itemRows.Scan(&productID, &productName, &productPicture, &quantity, &priceUnits, &priceNanos, &itemCurrencyCode); err != nil {
				itemRows.Close()
				return nil, status.Errorf(codes.Internal, "failed to scan order item: %v", err)
			}

			items = append(items, &pb.OrderHistoryItem{
				ProductId:     productID,
				ProductName:   productName,
				ProductPicture: productPicture,
				Quantity:      quantity,
				Price: &pb.Money{
					CurrencyCode: itemCurrencyCode,
					Units:        priceUnits,
					Nanos:        priceNanos,
				},
			})
		}
		itemRows.Close()

		orders = append(orders, &pb.OrderHistoryEntry{
			OrderId:            orderID,
			CreatedAt:          createdAt,
			Items:              items,
			TotalCost: &pb.Money{
				CurrencyCode: currencyCode,
				Units:        totalUnits,
				Nanos:        totalNanos,
			},
			ShippingTrackingId: trackingID,
		})
	}

	return &pb.GetOrderHistoryResponse{Orders: orders}, nil
}

