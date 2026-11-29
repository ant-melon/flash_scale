// Package kafka 封装 Kafka 同步生产者。
package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/IBM/sarama"
)

// Producer 是线程安全的同步生产者。
type Producer struct {
	p sarama.SyncProducer
}

// NewProducer 创建同步生产者，等待所有副本确认以降低丢消息风险。
func NewProducer(brokers []string) (*Producer, error) {
	cfg := sarama.NewConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Partitioner = sarama.NewHashPartitioner
	cfg.Producer.Timeout = 3 * time.Second
	p, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		return nil, fmt.Errorf("new sync producer: %w", err)
	}
	return &Producer{p: p}, nil
}

// Send 发送一条消息；key 决定分区，相同 key 落到同一分区以保证顺序。
func (p *Producer) Send(ctx context.Context, topic string, key, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.ByteEncoder(key),
		Value: sarama.ByteEncoder(value),
	}
	if _, _, err := p.p.SendMessage(msg); err != nil {
		return fmt.Errorf("send message to %s: %w", topic, err)
	}
	return nil
}

// Close 关闭生产者并释放连接。
func (p *Producer) Close() error {
	return p.p.Close()
}
