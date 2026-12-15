package common

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDataValidation(t *testing.T) {
	orderID, err := ID()
	if err != nil || !ValidOrder(orderID) {
		t.Fatalf("Ошибка создания ID: %q, %v", orderID, err)
	}
	if ValidOrder(strings.Repeat("z", 32)) || ValidOrder("") {
		t.Fatal("Проверка пропустила неправильный ID заказа")
	}

	invalidAmounts := []int64{-1, 0, MaxAmount + 1}
	for _, amount := range invalidAmounts {
		if ValidAmount(amount) {
			t.Fatalf("Некорректная сумма %d принята", amount)
		}
	}
	if !ValidAmount(1) || !ValidAmount(MaxAmount) {
		t.Fatal("Корректная сумма отклонена")
	}

	if ValidUser("") || ValidUser(" student-1") || !ValidUser("student-1") {
		t.Fatal("Ошибка проверки user_id")
	}

	payment := PaymentRequest{OrderID: orderID, UserID: "student-1", Amount: 1}
	if !payment.Valid() {
		t.Fatal("Корректный запрос оплаты отклонён")
	}

	result := PaymentResult{OrderID: orderID, Status: New}
	if result.Valid() {
		t.Fatal("Статус NEW недопустим для результата оплаты")
	}
}

func TestReadInvalidJSON(t *testing.T) {
	invalidBodies := []string{
		`{"amount":1} {}`,
		`{"amount":1,"other":2}`,
		`{"amount":1.5}`,
		`broken`,
	}

	for _, body := range invalidBodies {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/accounts/topup", strings.NewReader(body))

		var input struct {
			Amount int64 `json:"amount"`
		}
		if ReadJSON(recorder, request, &input) || recorder.Code != http.StatusBadRequest {
			t.Fatalf("Некорректный JSON принят: %s", body)
		}
	}
}