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
	// sarama原生的同步生产者（SyncProducer）。不让业务代码直接依赖第三方库的类型
	p sarama.SyncProducer
}

// NewProducer 创建同步生产者，等待所有副本确认以降低丢消息风险。
func NewProducer(brokers []string) (*Producer, error) {
	cfg := sarama.NewConfig()
	// 发送成功后，返回成功信息（分区、offset），同步生产者一般要打开
	cfg.Producer.Return.Successes = true
	// ack策略：WaitForAll = -1，等待所有副本都保存成功
	// 等待ISR里所有副本都写入成功，才给生产者返回ack，可靠性高，但延时长
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	// 分区器：HashPartitioner，根据key的hash值选择分区
	// 相关key -> partition的映射关系，固定同一个分区，保证同一个key的消息有序
	cfg.Producer.Partitioner = sarama.NewHashPartitioner
	// 生产者发送超时：3s，Kafka迟迟不给ack就超时返回失败
	cfg.Producer.Timeout = 3 * time.Second
	p, err := sarama.NewSyncProducer(brokers, cfg)
	if err != nil {
		// 保留原始error链，方便上层判断错误类型
		return nil, fmt.Errorf("new sync producer: %w", err)
	}
	return &Producer{p: p}, nil
}

// sarama原生的同步生产者（SyncProducer）的SendMessage本身不支持ctx，因此需要自己封装一层
// Send 发送一条消息；key 决定分区，相同 key 落到同一分区以保证顺序。
// 如果不需要消息有序，key传nil，随机选择分区
func (p *Producer) Send(ctx context.Context, topic string, key, value []byte) error {
	// 先检查ctx是否已经取消/超时
	if err := ctx.Err(); err != nil {
		return err
	}
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.ByteEncoder(key),
		Value: sarama.ByteEncoder(value),
	}
	// 同步发送：阻塞调用，直到拿到ack或者报错
	// 返回值是分区号和偏移量
	// 如果发送过程中上下文超时了，Send Message不会被中断，实际靠的是fg.Producer.Timeout配置的3秒超时
	if _, _, err := p.p.SendMessage(msg); err != nil {
		// %w把原始错误包进新错误里，上层仍然能用errors.Is判断错误类型
		return fmt.Errorf("send message to %s: %w", topic, err)
	}
	return nil
}

// Close 关闭生产者并释放TCP连接。刷新缓冲区，等待所有消息发送完成。
func (p *Producer) Close() error {
	return p.p.Close()
}
