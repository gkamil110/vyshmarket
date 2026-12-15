package common

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const OutboxSchema = `
CREATE TABLE IF NOT EXISTS outbox (
 id TEXT PRIMARY KEY,
 payload JSONB NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 sent_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (created_at, id) WHERE sent_at IS NULL;
`

// Сохраняем событие в текущей транзакции.
func AddOutbox(ctx context.Context, tx *sql.Tx, eventID string, event any) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO outbox (id, payload) VALUES ($1, $2::jsonb)`, eventID, string(payload))
	return err
}

func connectBroker(brokerURL string) (*amqp.Connection, *amqp.Channel, error) {
	conn, err := amqp.Dial(brokerURL)
	if err != nil {
		return nil, nil, err
	}
	channel, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	if err := declareQueues(channel); err != nil {
		conn.Close()
		return nil, nil, err
	}
	return conn, channel, nil
}

func declareQueues(channel *amqp.Channel) error {
	for _, queue := range []string{PaymentRequests, PaymentResults} {
		deadQueue := queue + ".dead"
		if _, err := channel.QueueDeclare(deadQueue, true, false, false, false, nil); err != nil {
			return err
		}

		args := amqp.Table{
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": deadQueue,
		}

		if _, err := channel.QueueDeclare(queue, true, false, false, false, args); err != nil {
			return err
		}
	}
	return nil
}

func RunPublisher(ctx context.Context, db *sql.DB, brokerURL, queue string) {
	for ctx.Err() == nil {
		err := publisherSession(ctx, db, brokerURL, queue)
		if ctx.Err() != nil {
			return
		}
		log.Printf("Outbox %s: %v; повтор подключения", queue, err)
		if !Pause(ctx, time.Second) {
			return
		}
	}
}

func publisherSession(ctx context.Context, db *sql.DB, brokerURL, queue string) error {
	conn, channel, err := connectBroker(brokerURL)
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := channel.Confirm(false); err != nil {
		return err
	}
	returned := channel.NotifyReturn(make(chan amqp.Return, 1))
	closed := channel.NotifyClose(make(chan *amqp.Error, 1))

	for ctx.Err() == nil {
		select {
		case closeErr, open := <-closed:
			if !open || closeErr == nil {
				return errors.New("канал публикации закрыт")
			}
			return fmt.Errorf("канал публикации закрыт: %w", closeErr)
		default:
		}

		messageCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		sent, err := sendPendingEvent(messageCtx, db, channel, queue, returned)
		cancel()

		if err != nil {
			return err
		}
		if !sent && !Pause(ctx, 200*time.Millisecond) {
			return ctx.Err()
		}
	}
	return ctx.Err()
}

func sendPendingEvent(ctx context.Context, db *sql.DB, channel *amqp.Channel, queue string, returned <-chan amqp.Return) (bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var eventID string
	var payload []byte

	// Берём одно неотправленное событие с блокировкой строки.
	err = tx.QueryRowContext(ctx, `SELECT id, payload FROM outbox WHERE sent_at IS NULL ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&eventID, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	message := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    eventID,
		Body:         payload,
	}

	confirmation, err := channel.PublishWithDeferredConfirmWithContext(ctx, "", queue, true, false, message)
	if err != nil {
		return false, err
	}
	if confirmation == nil {
		return false, errors.New("нет подтверждения публикации")
	}

	// Ждём подтверждение от брокера.
	confirmed, err := confirmation.WaitContext(ctx)
	if err != nil {
		return false, err
	}
	if !confirmed {
		return false, errors.New("брокер не подтвердил публикацию")
	}

	// Возврат сообщения приходит до подтверждения публикации.
	select {
	case failedMessage, open := <-returned:
		if !open {
			return false, errors.New("канал возвратов закрыт")
		}
		return false, fmt.Errorf("сообщение не попало в очередь: %s", failedMessage.ReplyText)
	default:
	}

	if _, err := tx.ExecContext(ctx, `UPDATE outbox SET sent_at=now() WHERE id=$1`, eventID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

var ErrInvalidMessage = errors.New("некорректное сообщение")

type MessageHandler func(context.Context, []byte) error

func RunConsumer(ctx context.Context, brokerURL, queue string, handle MessageHandler) {
	for ctx.Err() == nil {
		err := consumerSession(ctx, brokerURL, queue, handle)
		if ctx.Err() != nil {
			return
		}
		log.Printf("Приём из %s: %v; повтор подключения", queue, err)
		if !Pause(ctx, time.Second) {
			return
		}
	}
}

func consumerSession(ctx context.Context, brokerURL, queue string, handle MessageHandler) error {
	conn, channel, err := connectBroker(brokerURL)
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := channel.Qos(16, 0, false); err != nil {
		return err
	}

	messages, err := channel.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case delivery, open := <-messages:
			if !open {
				return errors.New("поток сообщений закрыт")
			}
			if err := handleDelivery(ctx, queue, delivery, handle); err != nil {
				return err
			}
		}
	}
}

func handleDelivery(ctx context.Context, queue string, delivery amqp.Delivery, handle MessageHandler) error {
	messageCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err := handle(messageCtx, delivery.Body)
	cancel()

	// Некорректное сообщение отправляем в очередь ошибок.
	if errors.Is(err, ErrInvalidMessage) {
		log.Printf("%s: сообщение %s отправлено в dead-letter", queue, delivery.MessageId)
		return delivery.Reject(false)
	}

	if err != nil {
		// При временной ошибке возвращаем сообщение в очередь.
		if nackErr := delivery.Nack(false, true); nackErr != nil {
			return nackErr
		}
		return err
	}

	// Подтверждаем только после успешной записи в БД.
	return delivery.Ack(false)
}