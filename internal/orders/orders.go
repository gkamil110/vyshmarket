package orders

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"vyshmarket/internal/common"
)

const Schema = common.OutboxSchema + `
CREATE TABLE IF NOT EXISTS orders (
 id TEXT PRIMARY KEY,
 user_id TEXT NOT NULL,
 amount BIGINT NOT NULL CHECK (amount > 0 AND amount <= 1000000000000),
 description TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'NEW' CHECK (status IN ('NEW','FINISHED','CANCELLED')),
 reason TEXT NOT NULL DEFAULT '',
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_user ON orders(user_id, created_at DESC, id);
`

type Order struct {
	ID          string    `json:"id"`
	UserID      string    `json:"user_id"`
	Amount      int64     `json:"amount"`
	Description string    `json:"description"`
	Status      string    `json:"status"`
	Reason      string    `json:"reason,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type Service struct{ DB *sql.DB }

type orderScanner interface{ Scan(...any) error }

const orderColumns = `id,user_id,amount,description,status,reason,created_at,updated_at`

func readOrder(row orderScanner) (Order, error) {
	var order Order
	err := row.Scan(&order.ID, &order.UserID, &order.Amount, &order.Description, &order.Status, &order.Reason, &order.CreatedAt, &order.UpdatedAt)
	return order, err
}

func (s Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", common.Health(s.DB))
	mux.HandleFunc("POST /orders", s.createOrder)
	mux.HandleFunc("GET /orders", s.listOrders)
	mux.HandleFunc("GET /orders/{id}", s.getOrder)
	return mux
}

func (s Service) Create(ctx context.Context, userID string, amount int64, description string) (Order, error) {
	orderID, err := common.ID()
	if err != nil {
		return Order{}, err
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return Order{}, err
	}
	defer tx.Rollback()

	order, err := readOrder(tx.QueryRowContext(ctx, `INSERT INTO orders (id,user_id,amount,description) VALUES ($1,$2,$3,$4) RETURNING `+orderColumns, orderID, userID, amount, description))
	if err != nil {
		return Order{}, err
	}

	// Заказ и событие оплаты сохраняем в одной транзакции.
	payment := common.PaymentRequest{OrderID: orderID, UserID: userID, Amount: amount}
	if err := common.AddOutbox(ctx, tx, orderID, payment); err != nil {
		return Order{}, err
	}
	if err := tx.Commit(); err != nil {
		return Order{}, err
	}
	return order, nil
}

func (s Service) createOrder(w http.ResponseWriter, r *http.Request) {
	userID, ok := common.User(w, r)
	if !ok {
		return
	}
	var input struct {
		Amount      int64  `json:"amount"`
		Description string `json:"description"`
	}
	if !common.ReadJSON(w, r, &input) {
		return
	}

	description := strings.TrimSpace(input.Description)
	if !common.ValidAmount(input.Amount) || description == "" || len(description) > 500 {
		common.Error(w, http.StatusBadRequest, "Укажите положительную сумму и описание до 500 байт")
		return
	}

	order, err := s.Create(r.Context(), userID, input.Amount, description)
	if err != nil {
		common.DBError(w, err)
		return
	}
	w.Header().Set("Location", "/orders/"+order.ID)
	common.JSON(w, http.StatusCreated, order)
}

func (s Service) listOrders(w http.ResponseWriter, r *http.Request) {
	userID, ok := common.User(w, r)
	if !ok {
		return
	}
	rows, err := s.DB.QueryContext(r.Context(), `SELECT `+orderColumns+` FROM orders WHERE user_id=$1 ORDER BY created_at DESC,id`, userID)
	if err != nil {
		common.DBError(w, err)
		return
	}
	defer rows.Close()

	userOrders := make([]Order, 0)
	for rows.Next() {
		order, err := readOrder(rows)
		if err != nil {
			common.DBError(w, err)
			return
		}
		userOrders = append(userOrders, order)
	}
	if err := rows.Err(); err != nil {
		common.DBError(w, err)
		return
	}
	common.JSON(w, http.StatusOK, userOrders)
}

func (s Service) getOrder(w http.ResponseWriter, r *http.Request) {
	userID, ok := common.User(w, r)
	if !ok {
		return
	}
	orderID := r.PathValue("id")
	if !common.ValidOrder(orderID) {
		common.Error(w, http.StatusNotFound, "Заказ не найден")
		return
	}

	order, err := readOrder(s.DB.QueryRowContext(r.Context(), `SELECT `+orderColumns+` FROM orders WHERE id=$1 AND user_id=$2`, orderID, userID))
	if errors.Is(err, sql.ErrNoRows) {
		common.Error(w, http.StatusNotFound, "Заказ не найден")
		return
	}
	if err != nil {
		common.DBError(w, err)
		return
	}
	common.JSON(w, http.StatusOK, order)
}

func (s Service) ApplyResult(ctx context.Context, body []byte) error {
	var result common.PaymentResult
	if json.Unmarshal(body, &result) != nil || !result.Valid() {
		return common.ErrInvalidMessage
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var currentStatus string
	err = tx.QueryRowContext(ctx, `SELECT status FROM orders WHERE id=$1 FOR UPDATE`, result.OrderID).Scan(&currentStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return common.ErrInvalidMessage
	}
	if err != nil {
		return err
	}

	// Завершённый заказ повторно не обновляем.
	switch currentStatus {
	case result.Status:
		return tx.Commit()
	case common.New:
		_, err = tx.ExecContext(ctx, `UPDATE orders SET status=$2,reason=$3,updated_at=now() WHERE id=$1`, result.OrderID, result.Status, result.Reason)
		if err != nil {
			return err
		}
	default:
		return common.ErrInvalidMessage
	}
	return tx.Commit()
}