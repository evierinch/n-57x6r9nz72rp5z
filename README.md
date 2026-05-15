# auto_scribe

`auto-scribe/` 是支持 `controller` / `worker` 角色的 **源码仓**。

## Source-local contract

- 主要入口：`cmd/ccg-auto-scribe`
- 运维文档：`docs/OPERATIONS.md`
- 构建清单：`Dockerfile`

## Build / test

```bash
go build ./cmd/ccg-auto-scribe
go test -p 1 ./...
```

## 说明

README 只描述源码入口、角色与本地验证命令；不在这里裁决任何仓外部署参数、启动覆盖设置或外部调度方式。
