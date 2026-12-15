package payments

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"vyshmarket/internal/common"
)

const Schema = common.OutboxSchema + `
CREATE TABLE IF NOT EXISTS accounts (
 user_id TEXT PRIMARY KEY,
 balance BIGINT NOT NULL DEFAULT 0 CHECK (balance >= 0 AND balance <= 9000000000000000)
);
CREATE TABLE IF NOT EXISTS inbox (
 order_id TEXT PRIMARY KEY,
 user_id TEXT NOT NULL,
 amount BIGINT NOT NULL CHECK (amount > 0 AND amount <= 1000000000000),
 received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 processed_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS inbox_pending ON inbox(received_at,order_id) WHERE processed_at IS NULL;
`

type Service struct{ DB *sql.DB }
type Account struct {
	UserID  string `json:"user_id"`
	Balance int64  `json:"balance"`
}

func (s Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", common.Health(s.DB))
	mux.HandleFunc("POST /accounts", s.createAccount)
	mux.HandleFunc("POST /accounts/topup", s.topUpAccount)
	mux.HandleFunc("GET /accounts/balance", s.getBalance)
	return mux
}

func (s Service) createAccount(w http.ResponseWriter, r *http.Request) {
	userID, ok := common.User(w, r)
	if !ok {
		return
	}
	account := Account{UserID: userID}
	err := s.DB.QueryRowContext(r.Context(), `INSERT INTO accounts(user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING RETURNING balance`, userID).Scan(&account.Balance)
	if errors.Is(err, sql.ErrNoRows) {
		common.Error(w, http.StatusConflict, "Счёт уже существует")
		return
	}
	if err != nil {
		common.DBError(w, err)
		return
	}
	common.JSON(w, http.StatusCreated, account)
}

func (s Service) topUpAccount(w http.ResponseWriter, r *http.Request) {
	userID, ok := common.User(w, r)
	if !ok {
		return
	}
	var input struct {
		Amount int64 `json:"amount"`
	}
	if !common.ReadJSON(w, r, &input) {
		return
	}
	if !common.ValidAmount(input.Amount) {
		common.Error(w, http.StatusBadRequest, "Некорректная сумма пополнения")
		return
	}
	// Прибавляем сумму к актуальному балансу одним UPDATE.
	account := Account{UserID: userID}
	maxCurrentBalance := common.MaxBalance - input.Amount
	err := s.DB.QueryRowContext(r.Context(), `UPDATE accounts SET balance=balance+$2 WHERE user_id=$1 AND balance <= $3 RETURNING balance`, userID, input.Amount, maxCurrentBalance).Scan(&account.Balance)
	if errors.Is(err, sql.ErrNoRows) {
		var accountExists bool
		err = s.DB.QueryRowContext(r.Context(), `SELECT EXISTS(SELECT 1 FROM accounts WHERE user_id=$1)`, userID).Scan(&accountExists)
		if err != nil {
			common.DBError(w, err)
			return
		}
		if accountExists {
			common.Error(w, http.StatusConflict, "Превышен допустимый баланс")
		} else {
			common.Error(w, http.StatusNotFound, "Счёт не найден")
		}
		return
	}
	if err != nil {
		common.DBError(w, err)
		return
	}
	common.JSON(w, http.StatusOK, account)
}

func (s Service) getBalance(w http.ResponseWriter, r *http.Request) {
	userID, ok := common.User(w, r)
	if !ok {
		return
	}
	account := Account{UserID: userID}
	err := s.DB.QueryRowContext(r.Context(), `SELECT balance FROM accounts WHERE user_id=$1`, userID).Scan(&account.Balance)
	if errors.Is(err, sql.ErrNoRows) {
		common.Error(w, http.StatusNotFound, "Счёт не найден")
		return
	}
	if err != nil {
		common.DBError(w, err)
		return
	}
	common.JSON(w, http.StatusOK, account)
}

// Сохраняем запрос в inbox до подтверждения сообщения.
func (s Service) SaveRequest(ctx context.Context, body []byte) error {
	var task common.PaymentRequest
	if json.Unmarshal(body, &task) != nil || !task.Valid() {
		return common.ErrInvalidMessage
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO inbox(order_id,user_id,amount) VALUES($1,$2,$3) ON CONFLICT(order_id) DO NOTHING`, task.OrderID, task.UserID, task.Amount)
	if err != nil {
		return err
	}
	// Проверяем, что повтор содержит те же данные.
	var savedUserID string
	var savedAmount int64
	err = tx.QueryRowContext(ctx, `SELECT user_id,amount FROM inbox WHERE order_id=$1`, task.OrderID).Scan(&savedUserID, &savedAmount)
	if err != nil {
		return err
	}
	if savedUserID != task.UserID || savedAmount != task.Amount {
		return common.ErrInvalidMessage
	}
	return tx.Commit()
}

func (s Service) RunInbox(ctx context.Context) {
	for ctx.Err() == nil {
		paymentCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		processed, err := s.ProcessOne(paymentCtx)
		cancel()

		delay := 200 * time.Millisecond
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("Inbox: %v", err)
			delay = time.Second
		} else if processed {
			continue
		}
		if !common.Pause(ctx, delay) {
			return
		}
	}
}

func (s Service) ProcessOne(ctx context.Context) (bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var task common.PaymentRequest
	err = tx.QueryRowContext(ctx, `SELECT order_id,user_id,amount FROM inbox WHERE processed_at IS NULL ORDER BY received_at,order_id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&task.OrderID, &task.UserID, &task.Amount)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	paymentResult := common.PaymentResult{OrderID: task.OrderID, Status: common.Finished}
	// Блокируем счёт на время оплаты.
	var balance int64
	err = tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE user_id=$1 FOR UPDATE`, task.UserID).Scan(&balance)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		paymentResult.Status, paymentResult.Reason = common.Cancelled, "Счёт не найден"
	case err != nil:
		return false, err
	case balance < task.Amount:
		paymentResult.Status, paymentResult.Reason = common.Cancelled, "Недостаточно средств"
	default:
		if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance=balance-$2 WHERE user_id=$1`, task.UserID, task.Amount); err != nil {
			return false, err
		}
	}
	// Списание, отметку inbox и результат сохраняем вместе.
	if err := common.AddOutbox(ctx, tx, task.OrderID, paymentResult); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE inbox SET processed_at=now() WHERE order_id=$1`, task.OrderID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}