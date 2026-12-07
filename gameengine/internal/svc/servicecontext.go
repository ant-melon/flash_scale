package svc

import (
	gameredis "flash-sale/internal/game/repository/redis"

	"flash-sale/gameengine/internal/config"
)

type ServiceContext struct {
	Config   config.Config
	GameRepo *gameredis.Repo
}

func NewServiceContext(c config.Config) *ServiceContext {
	repo, err := gameredis.New(c.RedisAddr, c.RedisPassword)
	if err != nil {
		panic(err)
	}
	return &ServiceContext{
		Config:   c,
		GameRepo: repo,
	}
}
