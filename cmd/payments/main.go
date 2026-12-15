package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"vyshmarket/internal/common"
	"vyshmarket/internal/payments"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	databaseURL := common.Env("DATABASE_URL", "postgres://market:market@localhost:5434/payments?sslmode=disable")
	paymentsDB, err := common.OpenDB(ctx, databaseURL, payments.Schema)
	if err != nil {
		log.Fatal(err)
	}
	defer paymentsDB.Close()

	paymentsService := payments.Service{DB: paymentsDB}
	brokerURL := common.Env("AMQP_URL", "amqp://market:market@localhost:5672/")

	// Принимаем запросы, обрабатываем оплату и отправляем результаты.
	go common.RunConsumer(ctx, brokerURL, common.PaymentRequests, paymentsService.SaveRequest)
	go paymentsService.RunInbox(ctx)
	go common.RunPublisher(ctx, paymentsDB, brokerURL, common.PaymentResults)

	log.Println("Payments Service запущен")
	if err := common.Serve(ctx, common.Env("HTTP_ADDR", ":8082"), paymentsService.Handler()); err != nil {
		log.Fatal(err)
	}
}
