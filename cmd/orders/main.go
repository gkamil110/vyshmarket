package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"vyshmarket/internal/common"
	"vyshmarket/internal/orders"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	databaseURL := common.Env("DATABASE_URL", "postgres://market:market@localhost:5433/orders?sslmode=disable")
	ordersDB, err := common.OpenDB(ctx, databaseURL, orders.Schema)
	if err != nil {
		log.Fatal(err)
	}
	defer ordersDB.Close()

	ordersService := orders.Service{DB: ordersDB}
	brokerURL := common.Env("AMQP_URL", "amqp://market:market@localhost:5672/")

	// Отправляем запросы на оплату и принимаем результаты.
	go common.RunPublisher(ctx, ordersDB, brokerURL, common.PaymentRequests)
	go common.RunConsumer(ctx, brokerURL, common.PaymentResults, ordersService.ApplyResult)

	log.Println("Orders Service запущен")
	if err := common.Serve(ctx, common.Env("HTTP_ADDR", ":8081"), ordersService.Handler()); err != nil {
		log.Fatal(err)
	}
}