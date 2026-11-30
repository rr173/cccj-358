# 知识门户搜索服务

Python 3.11 + FastAPI + SQLite（aiosqlite）实现的带快照语义、游标分页与
正文清除协议的搜索服务，无任何外部搜索引擎依赖。

## 运行

```bash
pip install fastapi aiosqlite httpx uvicorn pydantic
python -m search_service --db ./portal.db --port 8000 --training-admin trainadmin
pytest          # 78 个测试（含并发、断连、重启恢复、随机交错压力、培训签收）
```

所有请求用 `X-User` 头标识调用者（演示用，生产应换成认证令牌）。
`--training-admin` 是部署配置指定的培训管理员身份；不配置时没有任何人
能通过培训管理接口（失败关闭）。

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
| POST | `/packages` | 提交发布包（逐篇指定文档、现行修订、替换字段、审阅人） |
| GET | `/packages` | 列出与我相关的发布包（我提交的 / 我参与审阅的） |
| GET | `/packages/{id}` | 查看包与逐篇待审内容（需读权） |
| POST | `/packages/{id}/approve` | 审阅人按篇批准（`{"doc_id": "..."}`） |
| POST | `/packages/{id}/publish` | 提交者整包上线 |
| POST | `/packages/{id}/withdraw` | 提交者撤回已上线的包 |
| POST | `/admin/clock/advance` | 推进可控时钟（`{"seconds": n}`），顺带过期回收 |
| POST | `/admin/sweep` | 显式过期回收 |
| POST | `/admin/training/courses` | 培训管理员开设课程（名单、必修手册、受限资料） |
| GET | `/training/courses` | 我参与（学员/管理员）的课程与进度 |
| GET | `/training/courses/{id}` | 课程概况（管理员额外看到学员名单） |
| GET | `/training/courses/{id}/progress` | 学员签收进度与当前资格 |
| POST | `/training/courses/{id}/acknowledgements` | 学员签收手册（`{"doc_id", "rev_id"}`） |
| POST | `/training/courses/{id}/qualification` | 领取（或重领仍有效的）资格编号 |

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
清除标记、课程/名单/签收/资格。重启后旧会话、旧游标、旧修订文本、
清除状态、培训进度与资格全部可恢复。

## 培训签收与资格核发

操作员必须先完成手册培训，才能阅读实操资料（受限资料）。

### 课程

部署配置（`--training-admin`）指定唯一的培训管理员。管理员开课时指定：

- 学员名单（至少一人）；
- 一份或多份必修手册；
- 一份受限资料。

```http
POST /admin/training/courses
X-User: trainadmin
{"students": ["alice", "bob"], "manuals": ["m1", "m2"],
 "restricted_doc_id": "ops"}
```

- 手册与受限资料都必须是**已存在且未清除**的文档（不存在 404，已清除
  409）；开课后名单与资料固定，没有修改接口。
- 同一文档不得兼任两种角色（本课程内，以及**跨课程**）：任何一门课的
  手册不能是任何一门课的受限资料，反之亦然。
- 同一份受限资料可以由多门课程解锁；持有其中任意一门的有效资格即可读取。

### 签收

```http
POST /training/courses/{course_id}/acknowledgements
X-User: alice
{"doc_id": "m1", "rev_id": "<alice 此刻读到的现行修订>"}
```

- 只有名单内的学员能签收与领证（其他用户 403）。
- `doc_id` 必须是该课程必修手册；`rev_id` 必须是**此刻**的现行修订，
  且学员此刻对此手册有普通读权。旧修订或未来修订一律拒绝（409）。
- 重复签收（同一课程/手册/学员、同一现行修订）是幂等的：返回同一条
  签收，不改变仍然有效的签收及引用它的资格。

### 签收失效（永久）

以下任一事件使该学员**在该手册上**的签收永久失效：

1. 该手册的现行修订更换（普通写入，或发布包上线/撤回产生新修订）。
   即使新修订内容完全相同，也必须重新签收；
2. 该学员失去该手册的读权（撤权，或普通写入整组替换读权时被移出集合）。
   之后恢复读权**不会**复活旧签收；
3. 该文档被彻底清除（`POST /documents/{id}/purge`）。

失效是持久化的 `invalidated=1` 标记，不是删除；补签插入新记录、
重新领证得到新编号。失效只针对涉及的文档——同一课程其它手册上尚未
受影响的签收继续有效。

### 资格

```http
POST /training/courses/{course_id}/qualification
X-User: alice
```

- 所有必修手册都有一条**仍有效**的签收时才能领取，否则 409；
- 重领仍有效的资格返回**同一编号**（`reissued: true`），不新增记录；
- 资格引用它领取时使用的全部签收。任何一份失效，该编号即**永久无效**；
  补签后需要重新领取，旧编号不复用。

`GET /training/courses/{id}/progress` 返回每本手册的 `acknowledged`、
签收时钉住的 `rev_id`、受限资料当前是否可读与当前资格编号——只有标识
与状态，不包含任何正文，也不替学员保存正文副本。

### 受限资料的读取

受限资料的可读条件是：**普通读权 ∧ 至少一门以它为受限资料的课程的
当前有效资格**。

- 资格不能代替普通授权：没有读权时持有资格也读不到；
- 普通读权不会因为资格而扩大：非受限文档仍只看 `readers` 表；
- 规则统一用于 `GET /documents/{id}`、搜索启动与翻页（翻页时按**当前**
  资格重新判定，资格失效即静默跳过），以及发布包提交、待审可见性、
  按篇批准、上线与撤回里的读权判断；
- 原有搜索快照规则继续适用：启动时固化的候选与修订不变，资格只在
  实际返回内容前重新检查。

### 与现有能力的交互

- 普通写入、发布包上线与撤回、读权整组替换、撤权与彻底清除，都在与
  状态变更相同的写事务里完成签收失效，因此读取、签收与领证的可见结果
  与持久化状态一致；
- 课程、名单、手册列表、签收与资格全部在 SQLite，跨重启保存；
- 所有写入走 `DB.txn()` 串行化，并发签收/领证/换版可按某个先后顺序
  解释，已完成的变更影响其后发起的请求（并发签收最多产生一条有效签收，
  并发领证最多产生一个编号）。

### 调用示例：开课 → 签收 → 领证 → 读受限资料

```bash
# 1) 管理员建文档：m1 为手册、ops 为受限资料（readers 为普通读权）
curl -s -X POST localhost:8000/documents -H 'X-User: trainadmin' \
  -H 'content-type: application/json' \
  -d '{"doc_id":"m1","title":"安全手册","body":"...","readers":["alice"]}'
curl -s -X POST localhost:8000/documents -H 'X-User: trainadmin' \
  -H 'content-type: application/json' \
  -d '{"doc_id":"ops","title":"实操","body":"...","readers":["alice"]}'

# 2) 开课
curl -s -X POST localhost:8000/admin/training/courses -H 'X-User: trainadmin' \
  -H 'content-type: application/json' \
  -d '{"students":["alice"],"manuals":["m1"],"restricted_doc_id":"ops"}'
# => {"course_id":"<cid>", "manuals":["m1"], "restricted_doc_id":"ops", ...}

# 3) alice 读手册，拿到现行 rev_id
curl -s localhost:8000/documents/m1 -H 'X-User: alice'
# => {"rev_id":"<rid>", ...}

# 4) 签收、领证
curl -s -X POST localhost:8000/training/courses/<cid>/acknowledgements \
  -H 'X-User: alice' -H 'content-type: application/json' \
  -d '{"doc_id":"m1","rev_id":"<rid>"}'
curl -s -X POST localhost:8000/training/courses/<cid>/qualification \
  -H 'X-User: alice'
# => {"qual_id":"<qid>", "reissued": false, ...}

# 5) 现在可以读受限资料（普通读权 + 有效资格）
curl -s localhost:8000/documents/ops -H 'X-User: alice'
# => {"body":"...", ...}
```

管理员/`trainadmin` 自身的资格与读取规则相同，没有额外豁免。

## 发布包（多人协作编辑 → 审阅 → 一次上线 / 单独撤回）

一次编辑发布常同时改动几篇互相引用的手册。发布包把这些改动打包：同事先
审阅、提交者一次上线，之后还可单独撤回该包。

### 提交

```http
POST /packages
X-User: alice
{
  "documents": [
    {"doc_id": "d1", "base_rev_id": "<d1 现行修订>",
     "reviewers": ["bob", "carol"], "title": "新标题", "tags": ["a", "b"]},
    {"doc_id": "d2", "base_rev_id": "<d2 现行修订>",
     "reviewers": ["bob", "carol"], "body": "新正文"}
  ]
}
```

- **只有出现在请求里**的 `title` / `body` / `tags` 才纳入改动；省略的字段
  不会被本包替换。标题/正文按原文比较，标签按**集合**比较（顺序无关）。
- `base_rev_id` 必须是提交时刻的现行修订；提交者必须能读所有目标文档。
- 每篇至少两位审阅人，且都不能是提交者本人。
- 提交后改动即固定：后续普通写入不会改变待审内容。

### 审阅与可见性

- `GET /packages/{id}` 返回每篇的待审内容与预览。只有**提交者**与**该篇
  指定的审阅人**能看到待审内容，且必须**当前仍可读该篇**；其他读者一律
  403，无处可见。读权被撤回的审阅人看不到，也不能批准。
- 待审内容不进入普通文档读取（`GET /documents/{id}`）与搜索。
- 审阅人 `POST /packages/{id}/approve {"doc_id": ...}` 按篇批准；必须仍
  有该篇读权且在该篇审阅人名单内。重复批准幂等。

### 上线（整包原子）

`POST /packages/{id}/publish`，仅提交者：

1. 提交者须仍能读全部目标；
2. 每篇须有**两位当前仍可读该篇的指定审阅人**批准；
3. 逐篇比较被替换字段的当前值与提交时快照，任何一项不符就**整包拒绝**；
   标签按集合比较。
4. 全部通过后在一个写事务里为各篇生成新修订：被替换字段取新值，未替换
   字段沿用**上线当时**的当前值。普通读取与新搜索立即看到整包效果；已经
   开始的搜索沿用原快照（会话候选已固化为旧修订）。

### 撤回（按字段、可追溯）

`POST /packages/{id}/withdraw`，仅提交者，且须仍能读全部目标。

- **按字段**撤销该包自己的写入：若某字段现值的**最后一笔有效写入**来自
  该包，则恢复该字段最近一笔仍有效的写入；否则（后来有普通写入覆盖，或
  本就由普通写入提供）**保留现值**——即使后来写入的值恰好相同。
- 普通文档写入每次都为三个字段提供现值，同样记入该字段的写入历史并参与
  上述判断。
- 被撤回的包不会重新生效（不能再次上线）；撤回对所有目标要么一起生效、
  要么都不生效，并在新搜索中体现。
- 上线与撤回都只允许状态单向前进（submitted→published→withdrawn）；重送
  已成功的上线/撤回请求只是幂等返回，不新增修订、不改文档。所有变更经
  单一写事务串行化，结果可按某个提交顺序解释。

### 与清除协议的关系

沿用现有读权与 `POST /documents/{id}/purge`。目标文档一旦被清除：

- 涉及它的包不能再**首次上线**，也不能**撤回**（409）；
- 清除事务同时抹掉该篇在发布包存储里的待审新值、提交时快照、审阅人与
  批准记录，并把字段写入历史中该篇的旧值置空、标记失效。因此新功能的
  存储与接口都不会再读到该篇待审值或用于撤回的旧内容。

### 持久化

包、逐篇改动、审阅人、批准与字段写入历史全部在 SQLite；重启后仍可继续
审阅、上线与撤回已上线的包。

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
- `tests/test_packages.py`：发布包提交校验、待审可见性与隔离、按篇批准、
  整包上线与快照比较、字段级撤回（保留后来写入/恢复有效历史）、幂等与
  并发、清除拦截、跨重启审阅与撤回；
- `tests/test_restart_recovery.py`：会话/游标/旧修订跨重启、清除标记
  跨重启、过期状态跨重启；
- `tests/test_training.py`：管理员与课程校验（跨课程角色互斥、已清除
  文档）、名单外拒绝、现行修订/读权签收、重复签收幂等、换版/撤权/整组
  替换/清除导致的永久失效、不受影响签收保留、领证与重领同一编号、旧
  资格永久无效、受限资料"读权 ∧ 资格"、搜索与发布包中的资格判定、
  并发签收/领证/换版、跨重启；
- `tests/test_chaos.py`：随机交错的清除-翻页压力与并发撤权补页不变量。

并发测试通过 `app.state.hooks` 中默认空操作的异步钩子
（`before_holds_start` / `after_first_byte` / `between_items`）制造
确定性调度交错，不改变任何协议语义。
