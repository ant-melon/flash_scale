package svc

import (
	"context"

	adredis "flash-sale/internal/ad/repository/redis"

	"flash-sale/adengine/internal/config"

	"github.com/IBM/sarama"
)

// EventProducer 是 ReportEvent 所需的最小 producer 接口。
// 窄接口让 AdPlatformServer 的单测可以只用 fake 实现，不必启动真实 Kafka。
type EventProducer interface {
	SendMessage(msg *sarama.ProducerMessage) (partition int32, offset int64, err error)
	Close() error
}

type ServiceContext struct {
	Config config.Config
	AdRepo *adredis.Repo
	// Producer 用于 AdPlatform.ReportEvent 把媒体侧回传的事件写入 ad.events。
	Producer EventProducer
}

func NewServiceContext(c config.Config) *ServiceContext {
	repo, err := adredis.New(c.RedisAddr, c.RedisPassword)
	if err != nil {
		panic(err)
	}
	producer, err := newKafkaProducer(c.KafkaBrokers)
	if err != nil {
		panic(err)
	}
	// 学习用演示数据：启动时种入候选广告（Seed 幂等，重复启动不叠加）。
	seedDemoCandidates(repo)
	return &ServiceContext{
		Config:   c,
		AdRepo:   repo,
		Producer: producer,
	}
}

// Close 释放 ServiceContext 持有的资源，供 adengine 退出时调用。
func (s *ServiceContext) Close() {
	if s.Producer != nil {
		_ = s.Producer.Close()
	}
}

func newKafkaProducer(brokers []string) (sarama.SyncProducer, error) {
	cfg := sarama.NewConfig()
	cfg.Producer.Return.Successes = true
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Partitioner = sarama.NewHashPartitioner
	return sarama.NewSyncProducer(brokers, cfg)
}

func seedDemoCandidates(repo *adredis.Repo) {
	candidates := []adredis.Candidate{
		{ID: "ad-1001", Title: "云平台促销", LandingURL: "https://example.com/cloud", Bid: 120, CTR: 320},
		{ID: "ad-1002", Title: "开发者工具", LandingURL: "https://example.com/devtools", Bid: 95, CTR: 280},
		{ID: "ad-1003", Title: "在线课程", LandingURL: "https://example.com/course", Bid: 80, CTR: 450},
		{ID: "ad-1004", Title: "技术书籍", LandingURL: "https://example.com/book", Bid: 60, CTR: 200},
	}
	_ = repo.Seed(context.Background(), "feed", candidates)
}
