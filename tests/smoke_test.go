package smoke

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	"vyshmarket/internal/common"
	"vyshmarket/internal/orders"
	"vyshmarket/internal/payments"
)

var (
	smoke     = flag.Bool("smoke", false, "Проверка работающей системы")
	recovery  = flag.Bool("recovery", false, "Проверка восстановления")
	client    = &http.Client{Timeout: 10 * time.Second}
	baseURL   = common.Env("BASE_URL", "http://localhost:8080")
	rabbitAPI = common.Env("RABBIT_API", "http://localhost:15672") + "/api/"
)

type data = map[string]any

func require(t *testing.T, ok bool, message string) {
	t.Helper()
	if !ok {
		t.Fatal(message)
	}
}

func testID(t *testing.T) string {
	t.Helper()
	id, err := common.ID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func request(method, url, user string, body, result any, code int) error {
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-User-ID", user)
	if strings.HasPrefix(url, rabbitAPI) {
		req.SetBasicAuth("market", "market")
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != code {
		return fmt.Errorf("%s %s: HTTP %d, ожидали %d", method, url, res.StatusCode, code)
	}
	if result != nil {
		return json.NewDecoder(res.Body).Decode(result)
	}
	return nil
}

func api(t *testing.T, method, path, user string, body, result any, code int) {
	t.Helper()
	if err := request(method, baseURL+path, user, body, result, code); err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); {
		if condition() {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatal("Превышено время ожидания")
}

func createAccount(t *testing.T, user string) {
	t.Helper()
	var account payments.Account
	api(t, "POST", "/accounts", user, nil, &account, 201)
	require(t, account.UserID == user && account.Balance == 0, "Новый счёт не пустой")
}

func topUp(t *testing.T, user string, amount int64) int64 {
	t.Helper()
	var account payments.Account
	api(t, "POST", "/accounts/topup", user, data{"amount": amount}, &account, 200)
	return account.Balance
}

func balance(t *testing.T, user string) int64 {
	t.Helper()
	var account payments.Account
	api(t, "GET", "/accounts/balance", user, nil, &account, 200)
	return account.Balance
}

func createOrder(t *testing.T, user string, amount int64) orders.Order {
	t.Helper()
	var item orders.Order
	api(t, "POST", "/orders", user, data{"amount": amount, "description": "Тестовый заказ"}, &item, 201)
	require(t, item.ID != "" && item.Status == common.New && item.UserID == user && item.Amount == amount, "Некорректный новый заказ")
	return item
}

func getOrder(t *testing.T, user, id string) orders.Order {
	t.Helper()
	var item orders.Order
	api(t, "GET", "/orders/"+id, user, nil, &item, 200)
	return item
}

func waitPayment(t *testing.T, user, id string) orders.Order {
	t.Helper()
	var item orders.Order
	waitFor(t, func() bool {
		err := request("GET", baseURL+"/orders/"+id, user, nil, &item, 200)
		return err == nil && (item.Status == common.Finished || item.Status == common.Cancelled)
	})
	return item
}

func publish(t *testing.T, queue string, event data) {
	t.Helper()
	payload, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	// Разные message_id, но одинаковый order_id.
	var result map[string]bool
	err = request("POST", rabbitAPI+"exchanges/%2F/amq.default/publish", "", data{
		"properties":  data{"delivery_mode": 2, "content_type": "application/json", "message_id": testID(t)},
		"routing_key": queue, "payload": string(payload), "payload_encoding": "string",
	}, &result, 200)
	require(t, err == nil && result["routed"], fmt.Sprintf("Ошибка публикации: %v", err))
}

func waitQueues(t *testing.T, empty bool) {
	t.Helper()
	if empty {
		time.Sleep(6 * time.Second) // Обновление статистики RabbitMQ.
	}
	waitFor(t, func() bool {
		for _, queue := range []string{common.PaymentRequests, common.PaymentResults} {
			var info data
			if err := request("GET", rabbitAPI+"queues/%2F/"+queue, "", nil, &info, 200); err != nil {
				return false
			}
			if empty && (info["messages_ready"] != float64(0) || info["messages_unacknowledged"] != float64(0)) {
				return false
			}
		}
		return true
	})
}

func testBasic(t *testing.T) {
	user, other := "test-"+testID(t), "test-"+testID(t)
	api(t, "GET", "/accounts/balance", "", nil, nil, 400)
	api(t, "GET", "/accounts/balance", user, nil, nil, 404)
	createAccount(t, user)
	api(t, "POST", "/accounts", user, nil, nil, 409)
	api(t, "POST", "/accounts/topup", user, data{"amount": -1}, nil, 400)
	api(t, "POST", "/orders", user, data{"amount": 0, "description": "Ошибка"}, nil, 400)
	require(t, topUp(t, user, 1000) == 1000, "Ошибка пополнения")

	paid := waitPayment(t, user, createOrder(t, user, 300).ID)
	require(t, paid.Status == common.Finished && balance(t, user) == 700, "Ошибка оплаты")
	var list []orders.Order
	api(t, "GET", "/orders", user, nil, &list, 200)
	require(t, len(list) == 1 && list[0].ID == paid.ID, "Неверный список заказов")
	api(t, "GET", "/orders", other, nil, &list, 200)
	require(t, len(list) == 0, "Видны чужие заказы")
	api(t, "GET", "/orders/"+paid.ID, other, nil, nil, 404)

	rejected := waitPayment(t, user, createOrder(t, user, 800).ID)
	require(t, rejected.Status == common.Cancelled && balance(t, user) == 700, "Ошибка отказа в оплате")
	missing := waitPayment(t, other, createOrder(t, other, 10).ID)
	require(t, missing.Status == common.Cancelled && strings.Contains(missing.Reason, "не найден"), "Оплата без счёта")

	for i := 0; i < 5; i++ {
		publish(t, common.PaymentRequests, data{"order_id": paid.ID, "user_id": user, "amount": 300})
		publish(t, common.PaymentResults, data{"order_id": paid.ID, "status": common.Finished})
	}
	require(t, topUp(t, user, 500) == 1200, "Ошибка баланса")
	publish(t, common.PaymentRequests, data{"order_id": rejected.ID, "user_id": user, "amount": 800})
	waitQueues(t, true)
	require(t, balance(t, user) == 1200, "Повторное списание")
	require(t, getOrder(t, user, paid.ID) == paid && getOrder(t, user, rejected.ID) == rejected, "Повтор изменил заказ")
}

func testParallel(t *testing.T) {
	user := "test-" + testID(t)
	createAccount(t, user)
	const initial, deposit, cost, count = 2000, 15, 50, 20
	topUp(t, user, initial)
	created := make([]orders.Order, count)

	if !t.Run("operations", func(t *testing.T) {
		for i := range count {
			t.Run(fmt.Sprintf("topup-%d", i), func(t *testing.T) {
				t.Parallel()
				topUp(t, user, deposit)
			})
			t.Run(fmt.Sprintf("order-%d", i), func(t *testing.T) {
				t.Parallel()
				created[i] = createOrder(t, user, cost)
			})
		}
	}) {
		return
	}
	for _, item := range created {
		require(t, waitPayment(t, user, item.ID).Status == common.Finished, "Заказ не оплачен")
	}
	require(t, balance(t, user) == initial+count*(deposit-cost), "Неверный итоговый баланс")

	other := "test-" + testID(t)
	createAccount(t, other)
	topUp(t, other, 300)
	created = make([]orders.Order, 8)
	if !t.Run("limited_balance", func(t *testing.T) {
		for i := range created {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				t.Parallel()
				created[i] = createOrder(t, other, 100)
			})
		}
	}) {
		return
	}
	paid, cancelled := 0, 0
	for _, item := range created {
		switch waitPayment(t, other, item.ID).Status {
		case common.Finished:
			paid++
		case common.Cancelled:
			cancelled++
		}
	}
	require(t, paid == 3 && cancelled == 5 && balance(t, other) == 0, "Ошибка параллельных оплат")
}

func compose(t *testing.T, action, service string) {
	t.Helper()
	cmd := exec.Command("docker", "compose", action, service)
	cmd.Dir = ".."
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Docker Compose: %v: %s", err, output)
	}
}

func testRecovery(t *testing.T) {
	user := "test-" + testID(t)
	createAccount(t, user)
	topUp(t, user, 100)
	restored := false
	t.Cleanup(func() {
		if !restored {
			compose(t, "start", "rabbitmq")
		}
	})
	compose(t, "stop", "rabbitmq")
	pending := createOrder(t, user, 40)
	time.Sleep(2 * time.Second)
	require(t, getOrder(t, user, pending.ID).Status == common.New && balance(t, user) == 100, "Заказ не остался в ожидании")
	compose(t, "restart", "orders")
	compose(t, "start", "rabbitmq")
	restored = true
	require(t, waitPayment(t, user, pending.ID).Status == common.Finished && balance(t, user) == 60, "Оплата не восстановилась")
}

func TestSmoke(t *testing.T) {
	if !*smoke && !*recovery {
		t.Skip("Запустите систему и добавьте -args -smoke")
	}
	waitFor(t, func() bool {
		return request("GET", baseURL+"/health", "", nil, nil, 200) == nil
	})
	waitQueues(t, false)
	if *smoke {
		t.Run("Basic", testBasic)
		t.Run("Parallel", testParallel)
	}
	if *recovery {
		t.Run("Recovery", testRecovery)
	}
}
