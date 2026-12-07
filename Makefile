GO ?= go
# Go 1.27 已修复 macOS dyld LC_UUID 问题，保留空值以兼容旧版 Makefile 调用。
TEST_LDFLAGS ?=

.PHONY: help tidy build bin fmt-check test race precommit ci docker-build install-hooks run-seckill run-order run-gateway run-orderquery run-adgateway run-adengine run-adworker run-mediagateway run-gameengine run-gamegateway run-gameworker docker-up docker-down k8s-apply bench clean

help: ## 显示可用命令
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-18s\033[0m %s\n", $$1, $$2}'

tidy: ## 整理并下载依赖（生成 go.sum）
	$(GO) mod tidy

build: ## 编译全部包
	$(GO) build ./...

bin: ## 交叉编译十一个 Linux 二进制到 .bin/（供 distroless 镜像使用）
	mkdir -p .bin
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/seckill ./cmd/seckill
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/order ./cmd/order
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/gateway ./cmd/gateway
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/orderquery ./orderquery
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/adengine ./adengine
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/adgateway ./cmd/adgateway
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/adworker ./cmd/adworker
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/mediagateway ./cmd/mediagateway
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/gameengine ./gameengine
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/gamegateway ./cmd/gamegateway
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o .bin/gameworker ./cmd/gameworker

test: ## 运行单元测试
	$(GO) test $(TEST_LDFLAGS) ./... -v

race: ## 运行竞态检测
	$(GO) test -race $(TEST_LDFLAGS) ./...

fmt-check: ## 检查 Go 代码格式（不修改文件）
	@unformatted=$$(gofmt -l .); if [ -n "$$unformatted" ]; then echo "未格式化文件:"; echo "$$unformatted"; exit 1; fi

precommit: fmt-check ## 提交前检查：格式 + vet + 测试
	$(GO) vet ./...
	$(GO) test $(TEST_LDFLAGS) ./...

ci: precommit race docker-build ## 完整 CI 检查：格式 + vet + 测试 + 竞态 + 干净容器构建

docker-build: ## 用多阶段 Dockerfile 构建运行时镜像（Go 1.27.4）
	docker build -f deploy/docker/Dockerfile -t flash-sale:ci .

install-hooks: ## 安装 pre-commit 钩子（提交前自动跑检查）
	git config core.hooksPath .githooks

run-seckill: ## 本地启动秒杀 API
	$(GO) run ./cmd/seckill

run-order: ## 本地启动订单 Worker
	$(GO) run ./cmd/order

run-gateway: ## 本地启动网关
	$(GO) run ./cmd/gateway

run-orderquery: ## 本地启动订单查询 gRPC 服务
	$(GO) run ./orderquery -f orderquery/etc/order.yaml

run-adengine: ## 本地启动广告决策 gRPC 服务
	$(GO) run ./adengine -f adengine/etc/ad.yaml

run-adgateway: ## 本地启动广告网关
	$(GO) run ./cmd/adgateway

run-adworker: ## 本地启动广告事件 Worker
	$(GO) run ./cmd/adworker

run-mediagateway: ## 本地启动媒体侧网关（:8200）
	$(GO) run ./cmd/mediagateway

run-gameengine: ## 本地启动游戏抽奖 gRPC 服务（:9200）
	$(GO) run ./gameengine -f gameengine/etc/game.yaml

run-gamegateway: ## 本地启动游戏网关（:8300）
	$(GO) run ./cmd/gamegateway

run-gameworker: ## 本地启动开箱事件 Worker
	$(GO) run ./cmd/gameworker

docker-up: ## 启动本地依赖与服务
	docker compose -f deploy/docker-compose.yml up -d --build

docker-down: ## 停止本地编排
	docker compose -f deploy/docker-compose.yml down

k8s-apply: ## 部署到 K8s
	kubectl apply -f deploy/k8s/

bench: ## 压测秒杀接口
	bash scripts/benchmark.sh

clean: ## 清理构建产物
	$(GO) clean ./...
