// Package broker — готовые части работы с брокером. Менять нельзя.
//
// Потребителя создаёт NewConsumer; читает, коммитит и закрывает его
// отправщик сам, методами *kgo.Client:
//
//	fetches := cl.PollRecords(ctx, n)  // ждёт записи; при отмене ctx возвращается
//	fetches.Records()                  // записи в порядке разделов и смещений
//	cl.CommitRecords(ctx, records...)  // коммитит смещение за последней записью каждого раздела
//	cl.AllowRebalance()                // после обработки и коммита того, что вернул PollRecords
//	cl.Close()                         // выходит из группы и закрывает соединения
//
// Producer публикует в топик недоставленных, Lag считает отставание группы.
package broker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// NewConsumer создаёт клиента, читающего topic в группе group.
//
// Автоматический коммит выключен: смещения коммитит отправщик. Новая группа
// читает топик с начала. Ребалансировка откладывается, пока отправщик
// обрабатывает полученные записи: её разрешает вызов AllowRebalance, который
// обязателен после каждого PollRecords, вернувшего записи, и перед Close.
//
// Срок сессии — 6 секунд. Участника, убитого без выхода из группы, брокер
// считает живым до истечения этого срока и его разделы никому не отдаёт:
// отправщик, поднятый после KILL, начинает читать через несколько секунд.
// После Close участник выходит из группы сам, и задержки нет.
func NewConsumer(brokers []string, group, topic string) (*kgo.Client, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(6*time.Second),
		kgo.HeartbeatInterval(2*time.Second),
		kgo.AllowAutoTopicCreation(),
		kgo.FetchMaxWait(500*time.Millisecond),
	)
	if err != nil {
		return nil, fmt.Errorf("потребитель: %w", err)
	}
	return cl, nil
}

// Lag возвращает отставание группы по разделам топика: конец лога минус
// закоммиченное смещение. Раздел без закоммиченного смещения отстаёт
// на всё, что в нём хранится.
func Lag(ctx context.Context, cl *kgo.Client, group, topic string) (map[int32]int64, error) {
	lags, err := kadm.NewClient(cl).Lag(ctx, group)
	if err != nil {
		return nil, fmt.Errorf("отставание: %w", err)
	}
	g, ok := lags[group]
	if !ok {
		return nil, errors.New("отставание: группа не найдена")
	}
	if g.FetchErr != nil {
		return nil, fmt.Errorf("отставание: %w", g.FetchErr)
	}
	out := map[int32]int64{}
	for p, l := range g.Lag[topic] {
		if l.Err != nil {
			return nil, fmt.Errorf("отставание: раздел %d: %w", p, l.Err)
		}
		out[p] = l.Lag
	}
	return out, nil
}

// Producer публикует сообщения в один топик.
type Producer struct {
	cl *kgo.Client
}

// NewProducer создаёт публикующего клиента. Соединение устанавливается при
// первой публикации, поэтому недоступный брокер здесь ошибкой не считается.
func NewProducer(brokers []string, topic string) (*Producer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.AllowAutoTopicCreation(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
		// Буфер на одну запись: запись, ожидание которой оборвано по сроку,
		// остаётся в буфере и может дойти позже, а следующий Publish ждёт
		// места и обрывается по своему сроку. Так после долгого отказа
		// в топик попадает не больше одной лишней копии.
		kgo.MaxBufferedRecords(1),
		kgo.RecordDeliveryTimeout(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("публикация: %w", err)
	}
	return &Producer{cl: cl}, nil
}

// Publish записывает сообщение в топик и ждёт подтверждения.
//
// Ошибка означает, что подтверждения не было. Записал ли брокер сообщение,
// по ошибке узнать нельзя: подтверждение могло потеряться по дороге назад.
// Срок ctx соблюдается.
func (p *Producer) Publish(ctx context.Context, key, value []byte, headers map[string]string) error {
	rec := &kgo.Record{Key: key, Value: value}
	for k, v := range headers {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	done := make(chan error, 1)
	p.cl.Produce(ctx, rec, func(_ *kgo.Record, err error) { done <- err })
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
func (p *Producer) Close() {
	p.cl.Close()
}
