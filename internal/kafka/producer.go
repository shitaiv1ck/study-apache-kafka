package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Producer struct {
	producer *kgo.Client
	admin    *kadm.Client
}

func NewProducer(opt ...kgo.Opt) (*Producer, error) {
	producer, err := kgo.NewClient(opt...)
	if err != nil {
		return nil, err
	}

	admin := kadm.NewClient(producer)

	return &Producer{
		producer: producer,
		admin:    admin,
	}, nil
}

func (p *Producer) CreateTopic(ctx context.Context, topic string) error {
	if _, err := p.admin.CreateTopic(ctx, 3, 1, nil, topic); err != nil {
		return err
	}

	return nil
}

func (p *Producer) ProduceMessage(ctx context.Context, topic string, msg string) error {
	record := &kgo.Record{Topic: topic, Value: []byte(msg)}
	result := p.producer.ProduceSync(ctx, record)
	if result.FirstErr() != nil {
		return result.FirstErr()
	}

	return nil
}
