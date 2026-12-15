package main

import (
	"context"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os/signal"
	"strings"
	"syscall"

	"vyshmarket/internal/common"
)

func makeProxy(serviceURL string) http.Handler {
	targetURL, err := url.Parse(serviceURL)
	if err != nil || targetURL.Host == "" {
		log.Fatalf("Некорректный адрес сервиса: %q", serviceURL)
	}

	reverseProxy := httputil.NewSingleHostReverseProxy(targetURL)
	reverseProxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("Ошибка Gateway: %v", err)
		common.Error(w, http.StatusBadGateway, "Сервис недоступен")
	}
	return reverseProxy
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ordersProxy := makeProxy(common.Env("ORDERS_URL", "http://localhost:8081"))
	paymentsProxy := makeProxy(common.Env("PAYMENTS_URL", "http://localhost:8082"))

	router := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path

		switch {
		case path == "/health" && r.Method == http.MethodGet:
			common.JSON(w, http.StatusOK, map[string]string{"status": "ok"})
		case path == "/orders" || strings.HasPrefix(path, "/orders/"):
			ordersProxy.ServeHTTP(w, r)
		case path == "/accounts" || strings.HasPrefix(path, "/accounts/"):
			paymentsProxy.ServeHTTP(w, r)
		default:
			common.Error(w, http.StatusNotFound, "Маршрут не найден")
		}
	})

	log.Println("API Gateway запущен")
	if err := common.Serve(ctx, common.Env("HTTP_ADDR", ":8080"), router); err != nil {
		log.Fatal(err)
	}
}