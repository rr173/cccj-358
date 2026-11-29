# 知识门户搜索服务

Python 3.11 + FastAPI + SQLite（aiosqlite）实现的带快照语义、游标分页与
正文清除协议的搜索服务，无任何外部搜索引擎依赖。

## 运行

```bash
pip install fastapi aiosqlite httpx uvicorn pydantic
python -m search_service --db ./portal.db --port 8000
pytest          # 29 个测试（含并发、断连、重启恢复、随机交错压力）
```

所有请求用 `X-User` 头标识调用者（演示用，生产应换成认证令牌）。

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/documents` | 新建/更新文档（每次更新产生新修订，旧修订留给在途搜索） |
| GET | `/documents/{id}` | 按当前读权读取现行修订 |
| POST | `/documents/{id}/readers/grant` | 授权 |
| POST | `/documents/{id}/readers/revoke` | 撤权 |
| POST | `/search/sessions` | 启动搜索，返回会话与首页游标 |
| GET | `/search/pages?cursor=...` | 翻页（流式 JSON 响应） |
| DELETE | `/search/sessions/{id}` | 显式关闭会话并回收旧修订 |
| POST | `/documents/{id}/purge` | 彻底清除该文档所有修订的正文字节 |
| POST | `/admin/clock/advance` | 推进可控时钟（`{"seconds": n}`），顺带过期回收 |
| POST | `/admin/sweep` | 显式过期回收 |

## 关键语义如何落地

### 1. 搜索快照（会话）

`POST /search/sessions` 在**启动瞬间**计算一次：只收录此刻与查询匹配、
标签 AND 过滤通过、且用户**当时可读**的现行文档，按
「匹配次数降序、doc_id 升序」排序后，连同每条文档的修订 ID 一起写入
`session_candidates`。之后：

- 新增/修改文档不进入该会话（候选与修订 ID 已固化，翻页始终读旧修订行）；
- 会话后才获得读权的文档永远不会出现（启动时不在候选里）；
- 每次返回内容前都重新查 `readers` 表的**当前**读权，撤权即静默跳过，
  由后续候选补足页长；不返回总数，跳过项不产生错误、片段或任何额外字段；
- 重新授权只影响**尚未越过**的位置；已越过位置不回头。游标可任意重送，
  重送即从该位置按当前读权重新扫描。

### 2. 游标

`base64url(session_id|user|position)` + HMAC-SHA256（密钥持久化在
`meta` 表，重启后旧游标仍可验签）。跨用户重送、篡改、格式错误统一 403，
不区分原因以免泄露会话归属。游标只携带位置，命中文本全部在 SQLite，
不存在把文本塞进游标绕过持久化/清除的路径。

### 3. 清除协议（首字节语义）

读响应分两阶段（`purge.HoldRegistry`）：

1. `plan_page` 只为候选登记 **pending**（正文一个字节都没发出）；
2. 流式生成器真正迭代时先过门闩钩子，再逐条 `start()` 转成正式租约并
   **yield 首字节**，全部租约在生成器 `finally` 中释放
   （正常结束、异常、客户端断连 `GeneratorExit` 都覆盖）。

`POST /purge`：

1. `begin_purge` 置内存门闩——此后没有新响应能发出该文档首字节，
   尚未 `start` 的读取在 `start` 处静默失败；
2. `wait_drained` 等待所有**已开始**（首字节已发出）的响应结束；
   断连会释放租约，故不会永久卡死，另有真实时间超时兜底（超时返回 503，
   字节不动、门闩回滚、可重试）；
3. 在同一写事务内把该文档所有修订的 `title/body/tags_json` 置 NULL、
   删除 trigram、写 `purge_events` 标记。修订行与清除标记保留（元数据）。
4. 完成后文档进入内存 `_purged` 集合（重启时由 `purge_events` 重建），
   任何旧搜索都读不到这些字节；已清除的 doc_id 拒绝再次写入（409）。

### 4. 会话生命周期与旧修订回收

会话有 TTL（可控时钟判定，持久化 `expires_clock`）。显式关闭或过期会
删除会话与候选行，并回收「非现行、无存活会话引用、且无内存在读租约」
的旧修订；仍有响应在读的文档受租约保护，等响应结束后的下一次 GC 再清理。

### 5. 持久化与重启

除在读租约（进程死亡即意味着响应终止，无需持久化）外，全部状态都在
SQLite：文档/修订、读权、trigram 索引、会话/候选、游标 HMAC 密钥、
清除标记。重启后旧会话、旧游标、旧修订文本、清除状态全部可恢复。

## 检索实现

- 子串大小写不敏感，按**重叠出现**计数（标题 + 正文）；
- 标签按精确字符串做 AND（要求标签集合是文档标签的子集）；
- 每个修订写入时建小写 trigram 倒排（`rev_trigram` 表），查询取交集
  做候选预筛；查询短于 3 字符时回退全表扫描。预筛后仍以真实子串判断
  与计数为准，保证零误召回。

## 测试

- `tests/test_search_snapshot.py`：排序、标签 AND、快照隔离、撤权补页、
  旧游标重送、重新授权边界、跨用户/篡改游标、过期与关闭、清除静默跳过；
- `tests/test_purge_concurrency.py`：首字节前清除（响应被丢弃且零泄露）、
  首字节后清除（等待在读响应完成）、断连释放、ASGI 层断连、幂等、
  超时不删字节、GC 租约保护、多修订清除；
- `tests/test_restart_recovery.py`：会话/游标/旧修订跨重启、清除标记
  跨重启、过期状态跨重启；
- `tests/test_chaos.py`：随机交错的清除-翻页压力与并发撤权补页不变量。

并发测试通过 `app.state.hooks` 中默认空操作的异步钩子
（`before_holds_start` / `after_first_byte` / `between_items`）制造
确定性调度交错，不改变任何协议语义。
