# 上游同步指南（UPSTREAM SYNC）

本文档描述如何把上游 [Wei-Shaw/sub2api](https://github.com/Wei-Shaw/sub2api) 的更新合并进本 fork 的 `sqlite-local` 分支（SQLite + 进程内缓存版）。

**写给执行者（人或 AI）：严格按步骤执行，每步都有验证命令。不要跳步。所有命令在仓库根目录执行，除非另有说明。**

## 0. 背景知识（必须读完再动手）

本分支与上游的核心差异：

1. **数据库**：上游用 PostgreSQL，本分支用 SQLite（`modernc.org/sqlite` 纯 Go 驱动）。上游代码里的 PG 方言 SQL 在本分支已全部改写为 SQLite 方言。
2. **缓存**：上游用 Redis，本分支全部改为进程内内存实现（`backend/internal/repository/memory_store.go` + 各缓存文件）。**go.mod 里没有 go-redis、miniredis、lib/pq、testcontainers**。
3. **迁移**：上游的 228 个 PG 迁移文件（`backend/migrations/`）在本分支已删除，替换为 ent auto-migrate + `backend/internal/repository/schema_bootstrap.go` 的手工基线 DDL。
4. **安装向导**：本分支只需要 SQLite 路径 + 管理员账号（没有 PG/Redis 配置项）。

**分支布局**：`sqlite-local`（默认分支，我们的版本）；`main`（上游原版快照，仅用于对照）。

## 1. 同步流程（照做）

```bash
# 1.1 确认工作区干净（有未提交改动先提交）
git status --short          # 应为空

# 1.2 拉取上游最新代码（origin 指向上游官方仓库）
git fetch origin main

# 1.3 评估更新规模
git diff main origin/main --stat | tail -3          # 文件数与增删行数
git diff main origin/main --name-only > /tmp/upstream-changed.txt

# 1.4 检查上游改动的文件与我们重写过的文件是否重叠
git diff main HEAD --name-only | sort > /tmp/our-changed.txt   # 在 sqlite-local 分支上执行
comm -12 /tmp/upstream-changed.txt /tmp/our-changed.txt        # 重叠文件清单

# 1.5 合并
git checkout sqlite-local
git merge origin/main --no-edit
```

- **无冲突**：直接进入第 2 节检查。
- **有冲突**：见第 3 节。

## 2. 合并后必做检查（每次都要做，无论有无冲突）

上游新代码可能带回 PG/Redis 的写法，编译不一定能发现，必须主动检查：

```bash
cd backend

# 2.1 PG 方言检查（应无输出；有输出则需改写，改写规则见第 4 节）
git diff main origin/main -- "*.go" | grep "^+" | grep -v "_test.go" \
  | grep -E "::jsonb|::timestamptz|::text|date_trunc|NOW\(\)|ILIKE|jsonb_|FOR UPDATE|ANY\(\$|pq\.Array|lib/pq|go-redis|miniredis"

# 2.2 上游是否新增了迁移文件（本分支不消费迁移文件，但需要人工核对内容）
git diff main origin/main --name-only | grep "^backend/migrations/"
```

如果上游新增了迁移文件（`backend/migrations/NNN_xxx.sql`），逐个打开看内容：
- **新增表**：把最终形态的 `CREATE TABLE`（SQLite 方言）加进 `backend/internal/repository/schema_bootstrap.go` 的基线 DDL。
- **ALTER TABLE 加列**：如果表是 ent 管理的（`backend/ent/schema/*.go` 有对应文件），把字段加进 ent schema 并运行 `cd backend && go generate ./ent`；**NOT NULL 的 JSON 列必须同时加 DB 级默认值**（`.Annotations(entsql.DefaultExprs(map[string]string{dialect.SQLite: "'{}'", dialect.Postgres: "'{}'::jsonb"}))`），否则 ent 在 SQLite 上会整表重建、复制存量行时因 NOT NULL 失败；如果是原生 SQL 管理的表，改 `schema_bootstrap.go` 里对应的 `CREATE TABLE IF NOT EXISTS` 语句。**注意**：对已在运行的旧库，`CREATE TABLE IF NOT EXISTS` 不会补列——需要在 `backend/internal/repository/ent.go` 的 `repairSQLiteData` 里加幂等的补列逻辑（用 `PRAGMA table_info` 判断后再 ALTER TABLE ADD COLUMN）。
- **新增/修改触发器（TRIGGER）**：上游触发器在 SQLite 下不存在，必须在 Go 层实现等价逻辑（参考已有的移植：api_key_repo.go / user_repo.go / group_repo.go 里的 auth 缓存失效、usage_log_repo_insert.go 里的用量水位失效）。
- **种子数据 INSERT**：把种子移植到 `seedSQLiteData`（schema_bootstrap.go），保持幂等（INSERT OR IGNORE / ON CONFLICT DO NOTHING）。
- **RENAME COLUMN（ent 管理的表）**：ent 整表重建时会丢弃 schema 里不存在的旧列，必须在 `migrateSQLite` 调用 `client.Schema.Create` **之前**用 `ALTER TABLE ... RENAME COLUMN` 改名（参考 `migrateSQLiteGroupModelAllowlist`），事后回填来不及。

```bash
# 2.3 编译（必须通过）
cd backend && go build ./...

# 2.4 如果上游动了 wire 注入（新服务/新参数），重新生成
~/go/bin/wire ./cmd/server    # 没有 wire 则先 go install github.com/google/wire/cmd/wire@v0.7.0

# 2.5 全量测试（必须全绿）
go test ./... -count=1
```

## 3. 冲突解决原则

| 冲突文件类型 | 解决方式 |
|---|---|
| `backend/migrations/*`（我们已删除，上游修改了） | `git rm` 保持删除，然后按第 2.2 节人工核对迁移内容是否需要移植 |
| 我们整体重写的缓存文件（`*_cache.go` 等） | 保留我们的版本，然后把上游的**逻辑改动**手工移植到内存实现（不要直接采用上游文件，它依赖 Redis） |
| 我们改写过的 repo SQL 文件 | 保留我们的 SQLite 版本为基底，把上游的逻辑改动（新条件、新字段）用 SQLite 方言手工合入 |
| 测试文件断言不匹配（合并后测试失败） | 先跑 `go test` 看失败详情；多数是本分支改写后 SQL 文本/参数变了，更新测试断言以匹配当前实现（不要改实现去迁就旧断言） |
| README / 文档 / 配置示例 | 保留我们的版本，人工把上游的新增说明合入 |

## 4. PG → SQLite 改写速查表（上游新代码带回 PG 写法时用）

| PostgreSQL | SQLite（本分支） |
|---|---|
| `x::jsonb` / `x::text` / `x::timestamptz` | 删掉强转，或 `CAST(x AS TEXT)` |
| `a \|\| b`（jsonb 顶层合并） | 逐键 `json_set(extra, '$.k', json(:v))`；**不要**把包装对象整体塞进 json_set（会产生双重嵌套） |
| `extra @> '{"k":true}'` | `json_type(extra, '$.k') = 'true'` |
| `jsonb_typeof(x)` / `to_jsonb(x)` | `json_type(x)` / `json(x)` |
| `date_trunc('day', col)` | `strftime('%Y-%m-%d', col)`（注意时区：SQLite 时间为 UTC，边界在 Go 侧换算） |
| `NOW()` / `INTERVAL '7 days'` | Go 侧算好时间传入参数，或 `datetime('now','-7 days')` |
| `= ANY($1)` + `pq.Array(x)` | 动态拼接 `IN ($1,$2,...)`（参考 `int64InCondition` 辅助函数） |
| `ILIKE` | `LIKE`（ASCII 下等价） |
| `FOR UPDATE` / `FOR UPDATE SKIP LOCKED` | 删除（SQLite 单写者串行化）；队列语义用短事务 + `UPDATE ... RETURNING` |
| `pg_try_advisory_lock` | 进程内 `sync.Mutex.TryLock()` |
| `gen_random_uuid()` | Go 侧生成 UUID 传入 |
| `IS NOT DISTINCT FROM` | `IS` |
| JSON 列等值比较（`credentials = $1`） | `CAST(credentials AS TEXT) = $1`（ent 写 JSON 是 BLOB，直接比较恒为假） |
| JSON 子对象等值比较 | 文本比较键序敏感：期望值须与写入侧同一序列化路径（结构体 Marshal），参考 `canonicalizeProbeSnapshotJSON` |
| `$n` 占位符 | **保持不变**，modernc sqlite 支持 |

Redis 写法（上游新代码带回时）：改为进程内实现。简单 KV 用 `memoryStore`（Get/Set/Delete/SetNX/IncrWithTTL）；集合/有序集合/锁参考已有的内存实现文件（session_limit_cache.go、batch_image_queue.go 等）。pub/sub 改为进程内回调（参考 tls_fingerprint_profile_cache.go）。

## 5. 验证与发布

```bash
# 5.1 全量测试全绿后，构建完整二进制（前端先构建，产物嵌入后端）
cd ..  # 仓库根目录
make build

# 5.2 冒烟测试（全新目录验证安装流程）
mkdir -p /tmp/sub2api-smoke && cd /tmp/sub2api-smoke
AUTO_SETUP=true SERVER_PORT=8089 ADMIN_PASSWORD=test12345 \
  /path/to/repo/backend/bin/sub2api &
sleep 6
curl -s http://localhost:8089/health       # 应返回 {"status":"ok"}
kill %1

# 5.3 部署（原地升级，数据自动迁移，无需删库）
# 停掉旧进程，用新二进制启动即可。启动时会自动：补列（ent auto-migrate）、
# 跑基线 DDL（幂等）、跑数据修复（repairSQLiteData）。

# 5.4 提交并推送
git add -A && git commit -m "merge: upstream sync <上游版本号或日期>"
git push fork sqlite-local
```

## 6. 排错指引

- **运行时报 `no such column: xxx`**：上游迁移加的列没进 ent schema。按第 2.2 节处理，并参考提交 `8e04624` 的做法。
- **启动报 `ent schema migrate: ... copy rows from old table ... constraint failed: NOT NULL`**：上游给 ent 表加了 NOT NULL 且无 DB 默认值的列（多为 JSON 列）。按第 2.2 节给该字段加 `entsql.DefaultExprs` 默认值；列改名则要在 ent 迁移前先 RENAME。
- **合并后先在库副本上试跑再部署**：`sqlite3 data/sub2api.db ".backup '/tmp/x/data/sub2api.db'"` 复制一份，拷贝 config.yaml/.installed 后用新二进制在另一端口启动，确认 `/health` 正常且 `PRAGMA table_info` 能看到新列、行数不变。
- **CAS/身份校验类更新静默失败（如探针报 IDENTITY_CHANGED）**：检查 JSON 比较是否踩了 BLOB/TEXT 或键序的坑（第 4 节最后两行），参考提交 `c287b3f` 和 `59e5956`。
- **sqlmock 测试大量失败**：先确认是实现错了还是断言过期。本分支的实现以 SQLite 方言为准，多数情况是更新测试断言。
- **页面正常但某功能无数据**：先查库确认有数据（`python3 -c "import sqlite3; ..."`），没有数据多半是"还没真实调用"，不是 bug。

## 7. 变更记录（遇到同类问题先参考这些提交）

| 提交 | 内容 |
|---|---|
| `61772f5` | 初始改造（SQLite + 去 Redis 全量） |
| `1b8a46b` | 非 systemd 环境自重启（re-exec） |
| `8e04624` | 补齐迁移-only 列进 ent schema |
| `c287b3f` | JSON 列 BLOB/TEXT 比较修复（CAST） |
| `59e5956` | 探针快照双重嵌套修复 + CAS 规范化 + 测试对话框合并已同步模型 |
| `2b1ed12` | 首次上游同步合并（2026-08，Grok 系列） |
