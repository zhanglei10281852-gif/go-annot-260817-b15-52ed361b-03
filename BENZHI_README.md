# BENZHI_README

## 项目说明

- 项目：zhanglei10281852-gif/go-annot-260817-b15-52ed361b-03
- 项目用途：A local command-line automation tool for daily batch processing of battery-factory records (device maintenance, safety inspection, incoming-material quality inspection). It reads JSON records from configured input directories, merges them by production line, equipment and time bucket, validates required fields and numeric ranges, then emits traceable batch reports, battery consistency certificates, energy/labour summaries and an exception ledger.
- Go 工具链：`golang:1.26`
- 前端工具链：无

## 标准构建、运行和测试命令

进入容器后执行：

```bash
# 编译
cd '/app' && GOTOOLCHAIN=local go build ./...

# 启动
cd '/app' && GOTOOLCHAIN=local go run ./cmd/batchctl

# 测试
cd '/app' && GOTOOLCHAIN=local go test ./...
```

## Docker 构建和进入容器

```bash
chmod +x build_benzhi_docker.sh
./build_benzhi_docker.sh benzhi-task-208-amd64 linux/amd64
./build_benzhi_docker.sh benzhi-task-208-arm64 linux/arm64
docker run -it benzhi-task-208-amd64:latest
docker run -it --platform linux/arm64 benzhi-task-208-arm64:latest
```

## 题目验证命令

1. 预期退出码 0：`go test -timeout=30s -count=1 ./internal/ingest -run "^TestIngestCancelledContext(WithoutInputs)?$"`
2. 预期退出码 0：`go test -buildvcs=false -count=1 ./...`
3. 预期退出码 0：`GOTOOLCHAIN=local go build -buildvcs=false ./... && GOTOOLCHAIN=local go vet ./...`

## Bug 复现

Bug 现象、触发步骤和完整错误信息见 `BUG_REPRO.md`。
