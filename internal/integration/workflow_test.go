package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"testing"

	"vyshmarket/internal/common"
	"vyshmarket/internal/orders"
	"vyshmarket/internal/payments"
)

// Для каждого тестового сервиса создаём отдельную схему PostgreSQL.
func openTestDB(t *testing.T, schema string) *sql.DB {
	t.Helper()
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("Укажите TEST_DATABASE_URL для тестов PostgreSQL")
	}

	schemaID, err := common.ID()
	if err != nil {
		t.Fatal(err)
	}
	schemaName := "test_" + schemaID

	adminDB, err := sql.Open("postgres", databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { adminDB.Close() })

	if _, err := adminDB.Exec("CREATE SCHEMA " + schemaName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := adminDB.Exec("DROP SCHEMA " + schemaName + " CASCADE"); err != nil {
			t.Error(err)
		}
	})

	parsedURL, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	query := parsedURL.Query()
	query.Set("search_path", schemaName)
	parsedURL.RawQuery = query.Encode()

	db, err := sql.Open("postgres", parsedURL.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(20)

	if _, err := db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	return db
}

func sendRequest(handler http.Handler, method, path, userID, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	request.Header.Set("X-User-ID", userID)
	request.Header.Set("Content-Type", "application/json")

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func checkCode(t *testing.T, response *httptest.ResponseRecorder, expected int) {
	t.Helper()
	if response.Code != expected {
		t.Fatalf("HTTP %d, ожидали %d: %s", response.Code, expected, response.Body.String())
	}
}

func checkBalance(t *testing.T, handler http.Handler, userID string, expected int64) {
	t.Helper()
	response := sendRequest(handler, http.MethodGet, "/accounts/balance", userID, "")
	checkCode(t, response, http.StatusOK)

	var account payments.Account
	if err := json.Unmarshal(response.Body.Bytes(), &account); err != nil {
		t.Fatal(err)
	}
	if account.Balance != expected {
		t.Fatalf("Баланс %d, ожидали %d", account.Balance, expected)
	}
}

func getOutboxEvent(t *testing.T, db *sql.DB, eventID string) []byte {
	t.Helper()
	var payload []byte
	if err := db.QueryRow(`SELECT payload FROM outbox WHERE id=$1`, eventID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	return payload
}

func createTestOrder(t *testing.T, handler http.Handler, userID string, amount int64) orders.Order {
	t.Helper()
	body := fmt.Sprintf(`{"amount":%d,"description":"Тестовый заказ"}`, amount)
	response := sendRequest(handler, http.MethodPost, "/orders", userID, body)
	checkCode(t, response, http.StatusCreated)

	var order orders.Order
	if err := json.Unmarshal(response.Body.Bytes(), &order); err != nil {
		t.Fatal(err)
	}
	if order.Status != common.New {
		t.Fatalf("Ожидали статус NEW, получили %s", order.Status)
	}
	return order
}

func checkOrderStatus(t *testing.T, db *sql.DB, orderID, expected string) {
	t.Helper()
	var status string
	if err := db.QueryRow(`SELECT status FROM orders WHERE id=$1`, orderID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != expected {
		t.Fatalf("Статус %s, ожидали %s", status, expected)
	}
}

func savePayment(t *testing.T, ctx context.Context, service payments.Service, payload []byte) {
	t.Helper()
	if err := service.SaveRequest(ctx, payload); err != nil {
		t.Fatal(err)
	}
}

func processPayment(t *testing.T, ctx context.Context, service payments.Service) {
	t.Helper()
	processed, err := service.ProcessOne(ctx)
	if err != nil || !processed {
		t.Fatalf("Ошибка обработки оплаты: %t, %v", processed, err)
	}
}

func TestTransactionalWorkflow(t *testing.T) {
	ctx := context.Background()

	ordersService := orders.Service{DB: openTestDB(t, orders.Schema)}
	paymentsService := payments.Service{DB: openTestDB(t, payments.Schema)}

	ordersAPI := ordersService.Handler()
	paymentsAPI := paymentsService.Handler()

	buyerID := "student-1"
	otherID := "student-2"

	checkCode(t, sendRequest(paymentsAPI, http.MethodPost, "/accounts", buyerID, ""), http.StatusCreated)
	checkCode(t, sendRequest(paymentsAPI, http.MethodPost, "/accounts", buyerID, ""), http.StatusConflict)
	checkCode(t, sendRequest(paymentsAPI, http.MethodPost, "/accounts/topup", buyerID, `{"amount":1000}`), http.StatusOK)
	checkCode(t, sendRequest(paymentsAPI, http.MethodPost, "/accounts/topup", buyerID, `{"amount":-1}`), http.StatusBadRequest)
	checkCode(t, sendRequest(paymentsAPI, http.MethodGet, "/accounts/balance", otherID, ""), http.StatusNotFound)
	checkCode(t, sendRequest(ordersAPI, http.MethodPost, "/orders", buyerID, `{"amount":0,"description":"Тест"}`), http.StatusBadRequest)

	order := createTestOrder(t, ordersAPI, buyerID, 300)

	checkCode(t, sendRequest(ordersAPI, http.MethodGet, "/orders/"+order.ID, otherID, ""), http.StatusNotFound)

	paymentRequest := getOutboxEvent(t, ordersService.DB, order.ID)

	// Повторная доставка не должна приводить к двойному списанию.
	for i := 0; i < 5; i++ {
		savePayment(t, ctx, paymentsService, paymentRequest)
	}

	processPayment(t, ctx, paymentsService)
	checkBalance(t, paymentsAPI, buyerID, 700)

	savePayment(t, ctx, paymentsService, paymentRequest)
	if processed, err := paymentsService.ProcessOne(ctx); processed || err != nil {
		t.Fatalf("Повторная обработка: %t, %v", processed, err)
	}

	paymentResult := getOutboxEvent(t, paymentsService.DB, order.ID)
	for i := 0; i < 5; i++ {
		if err := ordersService.ApplyResult(ctx, paymentResult); err != nil {
			t.Fatal(err)
		}
	}

	checkOrderStatus(t, ordersService.DB, order.ID, common.Finished)

	// Проверяем отказ при недостаточном балансе.
	cancelledOrder := createTestOrder(t, ordersAPI, buyerID, 800)
	savePayment(t, ctx, paymentsService, getOutboxEvent(t, ordersService.DB, cancelledOrder.ID))

	processPayment(t, ctx, paymentsService)

	if err := ordersService.ApplyResult(ctx, getOutboxEvent(t, paymentsService.DB, cancelledOrder.ID)); err != nil {
		t.Fatal(err)
	}

	checkOrderStatus(t, ordersService.DB, cancelledOrder.ID, common.Cancelled)
	checkBalance(t, paymentsAPI, buyerID, 700)

	noAccountOrder := createTestOrder(t, ordersAPI, otherID, 30)
	savePayment(t, ctx, paymentsService, getOutboxEvent(t, ordersService.DB, noAccountOrder.ID))
	processPayment(t, ctx, paymentsService)

	var failedPayment common.PaymentResult
	if err := json.Unmarshal(getOutboxEvent(t, paymentsService.DB, noAccountOrder.ID), &failedPayment); err != nil || failedPayment.Status != common.Cancelled {
		t.Fatalf("Оплата без счёта: %+v, %v", failedPayment, err)
	}

	// Создаём конфликт в outbox, чтобы проверить откат списания.
	rollbackOrder := createTestOrder(t, ordersAPI, buyerID, 200)
	savePayment(t, ctx, paymentsService, getOutboxEvent(t, ordersService.DB, rollbackOrder.ID))

	if _, err := paymentsService.DB.Exec(`INSERT INTO outbox(id,payload) VALUES ($1,'{}')`, rollbackOrder.ID); err != nil {
		t.Fatal(err)
	}

	if _, err := paymentsService.ProcessOne(ctx); err == nil {
		t.Fatal("Ожидалась ошибка записи в outbox")
	}

	checkBalance(t, paymentsAPI, buyerID, 700)

	var notProcessed bool
	if err := paymentsService.DB.QueryRow(`SELECT processed_at IS NULL FROM inbox WHERE order_id=$1`, rollbackOrder.ID).Scan(&notProcessed); err != nil || !notProcessed {
		t.Fatalf("Задача должна остаться необработанной: %t, %v", notProcessed, err)
	}

	if _, err := paymentsService.DB.Exec(`DELETE FROM outbox WHERE id=$1`, rollbackOrder.ID); err != nil {
		t.Fatal(err)
	}

	processPayment(t, ctx, paymentsService)
	checkBalance(t, paymentsAPI, buyerID, 500)
}

func TestConcurrentBalance(t *testing.T) {
	ctx := context.Background()

	paymentsService := payments.Service{DB: openTestDB(t, payments.Schema)}
	paymentsAPI := paymentsService.Handler()

	userID := "student-1"

	const (
		initialBalance int64 = 1000
		paymentCount         = 30
		paymentAmount  int64 = 30
		topUpAmount    int64 = 5
	)

	checkCode(t, sendRequest(paymentsAPI, http.MethodPost, "/accounts", userID, ""), http.StatusCreated)
	checkCode(t, sendRequest(paymentsAPI, http.MethodPost, "/accounts/topup", userID, fmt.Sprintf(`{"amount":%d}`, initialBalance)), http.StatusOK)

	for i := 0; i < paymentCount; i++ {
		orderID, err := common.ID()
		if err != nil {
			t.Fatal(err)
		}

		payment := common.PaymentRequest{
			OrderID: orderID,
			UserID:  userID,
			Amount:  paymentAmount,
		}

		payload, err := json.Marshal(payment)
		if err != nil {
			t.Fatal(err)
		}
		savePayment(t, ctx, paymentsService, payload)
	}

	// Одновременно списываем деньги за заказы и пополняем счёт.
	var workers sync.WaitGroup

	for i := 0; i < paymentCount; i++ {
		workers.Add(2)

		go func() {
			defer workers.Done()
			processed, err := paymentsService.ProcessOne(ctx)
			if err != nil || !processed {
				t.Errorf("Ошибка оплаты: %t, %v", processed, err)
			}
		}()

		go func() {
			defer workers.Done()
			body := fmt.Sprintf(`{"amount":%d}`, topUpAmount)
			response := sendRequest(paymentsAPI, http.MethodPost, "/accounts/topup", userID, body)
			if response.Code != http.StatusOK {
				t.Errorf("Ошибка пополнения: %d %s", response.Code, response.Body.String())
			}
		}()
	}

	workers.Wait()

	expectedBalance := initialBalance - paymentCount*paymentAmount + paymentCount*topUpAmount
	checkBalance(t, paymentsAPI, userID, expectedBalance)

	var processedCount int
	if err := paymentsService.DB.QueryRow(`SELECT count(*) FROM inbox WHERE processed_at IS NOT NULL`).Scan(&processedCount); err != nil || processedCount != paymentCount {
		t.Fatalf("Обработано %d из %d: %v", processedCount, paymentCount, err)
	}
}