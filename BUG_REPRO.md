# Bug Reproduction

## 包的性质

当前 test_model_fix 保存的是被测模型修复后的结果源码，不是初始含 Bug 源码。要复现原始缺陷，必须检出下面固定的 parent SHA；不要在当前修复结果源码上期待重新出现修复前失败。生成系统使用的可信验证补丁和完整验证日志仅在本地留存，不提交到结果分支。

## 问题现象

当运行使用的 context 已经取消时，数据读取和完整流水线仍可能返回成功，并继续生成一个空结果，而调用方无法通过 errors.Is 识别 context.Canceled。请修复取消传播，确保已取消的运行立即以取消错误结束。

## 含 Bug 版本

- 仓库：zhanglei10281852-gif/go-annot-260817-b15-52ed361b-03
- 仓库地址：https://github.com/zhanglei10281852-gif/go-annot-260817-b15-52ed361b-03.git
- parent SHA：6830ca7b27d6ba10eab0a585af673b9499611385

## 复现步骤

```bash
git clone -- https://github.com/zhanglei10281852-gif/go-annot-260817-b15-52ed361b-03.git bug-repro
cd bug-repro
git checkout --detach 6830ca7b27d6ba10eab0a585af673b9499611385
go test -timeout=30s -count=1 ./internal/ingest -run "^TestIngestCancelledContext(WithoutInputs)?$"
```

## 双架构完整错误信息

### linux/amd64

- 容器内复现预期退出码：1
- 容器内复现实际退出码：1

stdout：

```text
$ go test -timeout=30s -count=1 ./internal/ingest -run "^TestIngestCancelledContext(WithoutInputs)?$"
--- FAIL: TestIngestCancelledContext (0.00s)
    ingest_test.go:131: Ingest error = <nil>, want context.Canceled
--- FAIL: TestIngestCancelledContextWithoutInputs (0.00s)
    ingest_test.go:142: Ingest error = <nil>, want context.Canceled
FAIL
FAIL	batchctl/internal/ingest	0.004s
FAIL

```

stderr：

```text
warning: internal/ingest/ingest_test.go has type 100755, expected 100644
warning: internal/ingest/ingest_test.go has type 100755, expected 100644

```

### linux/arm64

- 容器内复现预期退出码：1
- 容器内复现实际退出码：1

stdout：

```text
$ go test -timeout=30s -count=1 ./internal/ingest -run "^TestIngestCancelledContext(WithoutInputs)?$"
--- FAIL: TestIngestCancelledContext (0.01s)
    ingest_test.go:131: Ingest error = <nil>, want context.Canceled
--- FAIL: TestIngestCancelledContextWithoutInputs (0.00s)
    ingest_test.go:142: Ingest error = <nil>, want context.Canceled
FAIL
FAIL	batchctl/internal/ingest	0.147s
FAIL

```

stderr：

```text
warning: internal/ingest/ingest_test.go has type 100755, expected 100644
warning: internal/ingest/ingest_test.go has type 100755, expected 100644

```

## 通过条件

修复前读取层和编排层取消测试失败；修复后无论是否配置输入目录，已取消 context 都返回可由 errors.Is 识别的 context.Canceled，不生成成功结果，相关包和全量测试、构建及 go vet 均通过。
