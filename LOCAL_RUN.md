# 本地单文件运行指南（SQLite 版）

本分支（`sqlite-local`）是 sub2api 的本地化改造版：**纯 SQLite + 进程内缓存，无需 PostgreSQL、Redis、Docker**。

## 快速开始

```bash
# 前置：Go 1.26+、Node 18+ 与 pnpm（仅构建时需要）
make build          # 构建前端并嵌入，产出单个二进制 backend/bin/sub2api

./backend/bin/sub2api          # 直接运行
# 打开 http://localhost:8080 完成安装向导（只需填数据库文件路径 + 管理员账号）
```

数据默认落在运行目录的 `./data/sub2api.db`（WAL 模式）。备份整个目录即可完成迁移。

## 与上游（main 分支）的差异

- 存储：PostgreSQL → SQLite（`modernc.org/sqlite` 纯 Go 驱动，无 CGO）
- 缓存/队列/锁：Redis → 进程内内存实现（go-cache + 互斥锁），语义等价，但**仅支持单进程运行**，不要多开进程共享同一 db 文件
- 安装向导：简化为 SQLite 路径 + 管理员账号
- 已移除：Docker/compose/install.sh 部署路径不再维护（`deploy/` 目录为上游遗留，仅供参考）

## 同步上游更新

上游发布新版本后，按 [UPSTREAM_SYNC.md](UPSTREAM_SYNC.md) 执行合并（含 PG→SQLite 改写速查表与排错指引，可直接交给 AI 执行）。

## 常用命令

```bash
make build          # 一键构建单二进制
make test-backend   # 后端测试
./backend/bin/sub2api --version
```

## 资源占用

实测 macOS（M1 Pro）空闲 RSS 约 40–90MB，零外部服务依赖。
