package svc

import (
	mysqlrepo "flash-sale/internal/repository/mysql"
	"flash-sale/orderquery/internal/config"
)

type ServiceContext struct {
	Config    config.Config
	OrderRepo *mysqlrepo.Repo
}

func NewServiceContext(c config.Config) *ServiceContext {
	repo, err := mysqlrepo.New(c.MySQLDSN)
	if err != nil {
		panic(err)
	}
	return &ServiceContext{
		Config:    c,
		OrderRepo: repo,
	}
}
