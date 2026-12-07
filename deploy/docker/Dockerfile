FROM golang:1.27.4-alpine AS builder

ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY} \
    GOSUMDB=off

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/seckill ./cmd/seckill \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/order ./cmd/order \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/orderquery ./orderquery \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/adengine ./adengine \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/adgateway ./cmd/adgateway \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/adworker ./cmd/adworker \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mediagateway ./cmd/mediagateway \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gameengine ./gameengine \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gamegateway ./cmd/gamegateway \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gameworker ./cmd/gameworker

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/seckill /out/order /out/gateway /out/orderquery /
COPY --from=builder /out/adengine /out/adgateway /out/adworker /out/mediagateway /
COPY --from=builder /out/gameengine /out/gamegateway /out/gameworker /
USER nonroot:nonroot
EXPOSE 8080 8000 9000 9100 8100 8200 9200 8300
ENTRYPOINT ["/seckill"]
