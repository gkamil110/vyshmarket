package common

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	_ "github.com/lib/pq"
)

const (
	PaymentRequests       = "market.payment.requests"
	PaymentResults        = "market.payment.results"
	New                   = "NEW"
	Finished              = "FINISHED"
	Cancelled             = "CANCELLED"
	MaxAmount       int64 = 1_000_000_000_000
	MaxBalance      int64 = 9_000_000_000_000_000
)

type PaymentRequest struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  int64  `json:"amount"`
}

type PaymentResult struct {
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
}

func ValidUser(userID string) bool {
	return userID != "" && len(userID) <= 128 && strings.TrimSpace(userID) == userID
}

func ValidAmount(amount int64) bool {
	return amount > 0 && amount <= MaxAmount
}

func ValidOrder(orderID string) bool {
	if len(orderID) != 32 {
		return false
	}
	_, err := hex.DecodeString(orderID)
	return err == nil && strings.ToLower(orderID) == orderID
}

func (request PaymentRequest) Valid() bool {
	return ValidOrder(request.OrderID) && ValidUser(request.UserID) && ValidAmount(request.Amount)
}

func (result PaymentResult) Valid() bool {
	return ValidOrder(result.OrderID) && (result.Status == Finished || result.Status == Cancelled) && len(result.Reason) <= 250
}

func ID() (string, error) {
	// 16 случайных байт превращаем в 32 символа ID.
	var randomBytes [16]byte
	if _, err := rand.Read(randomBytes[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(randomBytes[:]), nil
}

func Env(name, defaultValue string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return defaultValue
}

func OpenDB(ctx context.Context, databaseURL, schema string) (*sql.DB, error) {
	db, err := sql.Open("postgres", databaseURL)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)

	// Ждём готовности БД и создаём таблицы.
	for {
		checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = db.PingContext(checkCtx)
		if err == nil {
			_, err = db.ExecContext(checkCtx, schema)
		}
		cancel()

		if err == nil {
			return db, nil
		}
		log.Printf("База данных ещё не готова: %v", err)
		if !Pause(ctx, time.Second) {
			db.Close()
			return nil, ctx.Err()
		}
	}
}

func Pause(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func JSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("Ошибка записи ответа: %v", err)
	}
}

func Error(w http.ResponseWriter, statusCode int, message string) {
	JSON(w, statusCode, map[string]string{"error": message})
}

func DBError(w http.ResponseWriter, err error) {
	log.Printf("Ошибка БД: %v", err)
	Error(w, http.StatusInternalServerError, "Внутренняя ошибка сервиса")
}

func User(w http.ResponseWriter, r *http.Request) (string, bool) {
	userID := r.Header.Get("X-User-ID")
	if !ValidUser(userID) {
		Error(w, http.StatusBadRequest, "Укажите корректный X-User-ID")
		return "", false
	}
	return userID, true
}

func ReadJSON(w http.ResponseWriter, r *http.Request, destination any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 16*1024)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(destination); err != nil {
		Error(w, http.StatusBadRequest, "Некорректный JSON")
		return false
	}
	// После первого JSON-объекта тело должно закончиться.
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		Error(w, http.StatusBadRequest, "Ожидается один JSON-объект")
		return false
	}
	return true
}

func Health(db *sql.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		checkCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if err := db.PingContext(checkCtx); err != nil {
			Error(w, http.StatusServiceUnavailable, "База недоступна")
			return
		}
		JSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
}

func Serve(ctx context.Context, address string, handler http.Handler) error {
	server := &http.Server{
		Addr:              address,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serverErr := make(chan error, 1)
	go func() { serverErr <- server.ListenAndServe() }()

	select {
	case err := <-serverErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("остановка HTTP: %w", err)
		}
		return nil
	}
}