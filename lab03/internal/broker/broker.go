// Package broker — клиент брокера сообщений. Дан готовым, менять нельзя.
//
// От брокера в этой практике нужна одна операция: записать сообщение в топик
// и дождаться подтверждения. Publish возвращает nil, только когда брокер
// подтвердил запись.
package broker

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Client публикует сообщения в один топик.
type Client struct {
	cl *kgo.Client
}

// New создаёт клиента. Соединение с брокером устанавливается при первой
// публикации, поэтому недоступный брокер здесь ошибкой не считается.
func New(brokers []string, topic string) (*Client, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.AllowAutoTopicCreation(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
		// Буфер на одну запись. Пока брокер лежит, запись, отправка которой
		// оборвана по сроку, остаётся в буфере и может дойти позже; следующий
		// Publish ждёт места в буфере и обрывается по своему сроку. Так после
		// долгого отказа в топик попадает не больше одной лишней копии.
		kgo.MaxBufferedRecords(1),
		kgo.RecordDeliveryTimeout(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("клиент брокера: %w", err)
	}
	return &Client{cl: cl}, nil
}

// Publish записывает сообщение с ключом key в топик и ждёт подтверждения.
//
// Ошибка означает, что подтверждения не было. Записал ли брокер сообщение,
// по ошибке узнать нельзя: подтверждение могло потеряться по дороге назад.
//
// Срок ctx соблюдается: по его истечении Publish возвращает ошибку, даже если
// запись уже ушла к брокеру и подтверждение ещё может прийти.
func (c *Client) Publish(ctx context.Context, key string, value []byte) error {
	rec := &kgo.Record{Key: []byte(key), Value: value}
	done := make(chan error, 1)
	// ProduceSync учитывает ctx, только пока запись ждёт места в буфере,
	// поэтому ожидание подтверждения сделано здесь.
	c.cl.Produce(ctx, rec, func(_ *kgo.Record, err error) { done <- err })
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("публикация: %w", err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("публикация: подтверждения нет: %w", ctx.Err())
	}
}

// Close закрывает соединения с брокером.
func (c *Client) Close() {
	c.cl.Close()
}
