# OPERATIONS.md

recorded_at: 2026-05-10 23:08:08 CST
scope: current workspace local contract only; no deploy/provider mutation implied

## 已确认

### 角色
- `ccg-auto-scribe` 支持 `controller` / `worker` 两种角色；`AUTO_SCRIBE_ROLE` 缺失时默认 `controller`。
- controller 侧负责 reports / proposals / PR sync / action execution 等治理面；worker 侧不强依赖 Postgres。

### 本地构建与监听
- 构建命令：`go build ./cmd/ccg-auto-scribe`
- 基础入口：`/` -> `/ui` redirect、`/ping`
- 只读面（read-only role 起）：`/health`、`/credentials/overview`、`/observations`、`/reports/latest`、`/reports/history`、`/proposals/patch/{id}`、`/prs/*`、`/calls/search`、`/errors/top`、`/actions/audit`、`/actions/mode`、`/ui`
- ops 面（ops role 起）：`/credentials/oauth/confirm`、`/proposals/note`、`/proposals/patch`、`/proposals/patch/{id}/promote-pr`、`/prs/{id}/sync`、`/actions/mode`、`/actions/dry-run`、`/actions/plan`、`/actions/execute`
- 监听地址由 `PORT` 控制，默认 3000。

### 路由与鉴权边界
- preferred auth env：`AUTO_SCRIBE_READ_ONLY_KEY`、`AUTO_SCRIBE_OPS_KEY`、`AUTO_SCRIBE_ADMIN_KEY`
- compatibility fallback：`ADMIN_KEY` 视为 admin
- 所有请求经过 audit middleware；action/proposal/pr surfaces 只在 ops 权限下可写

### 运行依赖环境变量
- 角色与数据库：`AUTO_SCRIBE_ROLE`、`AUTO_SCRIBE_DATABASE_URL` 或 `DATABASE_URL`
- Queue：`AUTO_SCRIBE_REDIS_URL` 或 `REDIS_URL`
- MySQL shadow：`AUTO_SCRIBE_MYSQL_SHADOW_ENABLED`、`AUTO_SCRIBE_MYSQL_URL`
- Auth：`AUTO_SCRIBE_READ_ONLY_KEY`、`AUTO_SCRIBE_OPS_KEY`、`AUTO_SCRIBE_ADMIN_KEY`、`ADMIN_KEY`

## 未确认
- 本文档只约束源码内可见角色、路由与环境变量。
- 任意仓外部署参数、旧启动覆盖状态或外部调度方式，都不在这里裁决。

## 本地验证
- `go test -p 1 ./...`
- `go build ./cmd/...`
