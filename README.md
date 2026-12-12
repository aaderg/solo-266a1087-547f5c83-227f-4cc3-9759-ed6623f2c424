# WARC 持久卷入库 API（warc-archive）

把抓取器产出的 **WARC/1.1** 文件（**每条 WARC 记录各自是一个 gzip 成员**的多成员 `.warc.gz`）
持久化到 Docker 命名卷，提供带请求号幂等上传、按网址流式导出、正文跨文件去重、
逐类损坏整份拒收（返回原因与**压缩字节偏移**）、删除与空间回收、强杀重启 durability 的 HTTP 服务。

仅依赖 Python 3.11 标准库，无需 `pip install`；可直接 `docker compose up --build` 启动。

---

## 1. 快速开始

```bash
# 在仓库根目录
docker compose up --build -d
docker compose ps                 # 健康检查应为 healthy
curl -s http://localhost:8080/health
```

- 主 API 端口：**8080**（compose 同时发布 8000、5000 作为兼容端口，三个端口提供同一套 API）。
- 数据全部写入命名卷 `warc-archive-data`（容器内 `/data`），容器重建/重启不丢数据。
- 自定义宿主主端口：`HOST_PORT=18080 docker compose up -d`。

不用 Docker 时（需要 Python ≥ 3.11）：

```bash
WARC_DATA_DIR=./.runtime-data WARC_PORT=8080 \
  python3 -m warcarchive.server
```

自带样本与一键端到端自检：

```bash
python3 tools/make_samples.py     # （重新）生成 samples/ 下的多次抓取与损坏样本
python3 tools/verify.py           # 自动拉起临时服务，跑 120+ 项断言（含 kill -9）
# 或对已运行的服务执行：
python3 tools/verify.py --base-url http://127.0.0.1:8080
```

---

## 2. 上传格式约定

上传体是**原始字节**：一串首尾相接的 gzip 成员，每个成员解压后恰好是一条完整 WARC/1.1 记录：

```
WARC/1.1\r\n
WARC-Record-ID: <urn:uuid:...>\r\n
WARC-Type: response\r\n
WARC-Target-URI: http://example.com/\r\n
WARC-Date: 2026-12-11T10:00:00Z\r\n
WARC-Payload-Digest: sha1:<RFC4648 base32>\r\n
Content-Length: <N>\r\n
\r\n
<N 字节块：HTTP 响应头 + CRLFCRLF + HTTP 正文>
\r\n\r\n                         # 记录尾终止符（任务样本约定为两个 CRLF）
```

解析器手工走 gzip 帧（魔数/FLG/FEXTRA/FNAME/FCOMMENT/FHCRC、raw-deflate、CRC32/ISIZE），
因此能精确给出**出错成员在上传文件中的压缩字节起始偏移**。

校验规则（任一不满足即 **HTTP 400 整份拒收**，数据库与已有文件不变）：

| 情况 | `code` | `offset` 含义 |
|---|---|---|
| 版本行不是 `WARC/1.1` | `BAD_VERSION` | 出错成员压缩起始偏移 |
| 缺 `WARC-Record-ID` | `MISSING_RECORD_ID` | 同上 |
| 缺/非法 `Content-Length` | `MISSING_CONTENT_LENGTH` / `BAD_CONTENT_LENGTH` | 同上 |
| `Content-Length` 越界或记录截断 | `LENGTH_OUT_OF_BOUNDS` / `RECORD_TRUNCATED` | 同上 |
| 记录尾缺少两个 CRLF（终止符异常） | `TAIL_CRLF_MISSING` | 同上 |
| gzip 魔数/头错、成员损坏、截断、CRC/ISIZE 不符 | `GZIP_BAD_MAGIC` / `GZIP_BAD_HEADER` / `GZIP_CORRUPT` / `GZIP_TRUNCATED` | 同上 |
| response 的 `WARC-Payload-Digest` 与 HTTP 头之后正文不符 | `DIGEST_MISMATCH` | 同上 |
| 同一上传内 `WARC-Record-ID` 重复 | `DUPLICATE_RECORD_ID` | 第二次出现的成员偏移 |
| 文件中没有记录 | `EMPTY_WARC` | 0 |

> 尾部兼容：规范要求的 `CRLFCRLF`（两个 CRLF）严格按任务约定校验；同时接受 WARC 标准的
> 单个 `CRLF` 终止符。终止符被整体删除/残缺（损坏样本）一律拒收。
>
> 摘要编码兼容 WARC 标准的 `sha1:BASE32`（小写/带 padding 亦可），也接受 `sha1:<hex>`、
> `sha256:` 与 base64；算法取前缀（默认 sha1）。摘要只计算 **HTTP 头分隔 `CRLFCRLF` 之后的正文**。

错误响应同时提供机器码、中文原因和偏移，便于测试断言：

```json
{
  "ok": false,
  "code": "DUPLICATE_RECORD_ID",
  "reason": "记录号重复：WARC-Record-ID '<urn:uuid:dup>' 在同一上传的第 2 条记录（压缩字节偏移 271）中再次出现，整份拒收",
  "message": "……（同 reason）",
  "offset": 271,
  "compressed_offset": 271,
  "member_index": 1,
  "error": { "code": "DUPLICATE_RECORD_ID", "reason": "……", "offset": 271, "compressed_offset": 271, "member_index": 1 }
}
```

---

## 3. HTTP API

所有接口同时提供 `/api/...` 与短别名（`/upload`、`/export`、`/records`、`/urls`、`/receipt` 等），
并兼容 `/api/v1/...` 前缀。JSON 响应统一带 `ok` 字段。

### 3.1 上传（带请求号，幂等）

请求号可通过以下任一方式提供（优先级：路径 > 头 > 查询串 > multipart 字段）：

- 路径：`PUT|POST /api/uploads/<request_id>`（推荐）
- 头：`X-Request-Id`（亦识别 `X-Request-No`、`X-Request-Number`、`X-Request-Key`、
  `X-Idempotency-Key`、`Request-Id`）
- 查询：`?request_id=`（亦识别 `request_no` / `requestId` / `id`）
- `multipart/form-data`：字段 `request_id` + 文件字段 `file`（亦识别 `warc/upload/data/...`）

请求体为 WARC gzip 字节（`Content-Type: application/gzip` 或 `application/octet-stream`；
multipart 亦可）。

```bash
# 首次上传 -> 200，返回回执
curl -s -X PUT http://localhost:8080/api/uploads/req-20261211-001 \
  -H 'Content-Type: application/gzip' \
  --data-binary @samples/multi_fetch.warc.gz | jq .

# 同号 + 完全相同字节重交 -> 200，返回【原回执字节】，响应头 X-Idempotent-Replay: true
curl -s -i -X PUT http://localhost:8080/api/uploads/req-20261211-001 \
  -H 'Content-Type: application/gzip' \
  --data-binary @samples/multi_fetch.warc.gz | head -20

# 同号但内容不同 -> 409 REQUEST_ID_CONFLICT（原回执不受影响）
curl -s -o /dev/null -w '%{http_code}\n' -X PUT \
  http://localhost:8080/api/uploads/req-20261211-001 \
  --data-binary @samples/corrupt/bad_digest.warc.gz
```

回执关键字段：

```json
{
  "ok": true,
  "id": "req-20261211-001",
  "request_id": "req-20261211-001",
  "status": "committed",
  "content_sha256": "...上传原始字节 SHA-256...",
  "size_bytes": 2265,
  "record_count": 6,
  "response_count": 6,
  "committed_at": 1797013506.8,
  "records": [
    {
      "index": 0,
      "id": "979eb39f-...", "uid": "979eb39f-...",
      "record_id": "<urn:uuid:home-fetch-001-...>",
      "type": "response",
      "url": "http://example.com/",
      "member_index": 0,
      "offset": 0, "compressed_offset": 0,
      "record_size": 3523, "body_size": 3200,
      "digest": "sha1:...."
    }
  ]
}
```

幂等判定基于**请求号 + 上传字节 SHA-256/长度**；同号同内容返回存储的原回执，
同号异内容返回 `409` 且不覆盖。并发同号上传由进程内串行锁 + SQLite 事务保证只提交一次。

### 3.2 回执与列表

```bash
GET /api/uploads/<request_id>     # 原回执（字节与首次响应一致）；未知 -> 404
GET /api/uploads                 # 全部回执（最近在前）
GET /api/receipt/<request_id>    # 别名
```

### 3.3 按网址列出抓取

```bash
GET /api/urls                                    # 每个 URL 的抓取次数/时间/正文字节
GET /api/urls/http%3A%2F%2Fexample.com%2F       # 某 URL 的全部抓取元数据（路径里也可直接放未编码 URL）
GET /api/records?url=http%3A%2F%2Fexample.com%2F
GET /api/fetches?url=...
```

每条记录含内部 `uid` 与 WARC `record_id`（带尖括号原值）、压缩偏移、所属请求号等。

### 3.4 按网址流式导出（逐记录 gzip 成员）

```bash
# 默认 format=gz：响应体是多成员 gzip，每个成员解压后与【原记录逐字节一致】
curl -s -D - -o home.warc.gz \
  'http://localhost:8080/api/export?url=http%3A%2F%2Fexample.com%2F'
# 路径式别名：
curl -s -o home.warc.gz 'http://localhost:8080/api/urls/http%3A%2F%2Fexample.com%2F/export'
# 未压缩 WARC 流（各记录解压后字节顺序拼接）：
curl -s -o home.warc 'http://localhost:8080/api/export?url=...&format=warc'
# 按整个上传导出：
curl -s -o all.warc.gz http://localhost:8080/api/uploads/req-20261211-001/export
```

响应头含 `X-Record-Count`。导出采用 **HTTP chunked + 固定 64KiB 分块 + 流式 raw-deflate**，
不在内存中拼接整条记录，内存占用不随记录长度增长；客户端慢读时服务端线程自然背压。

**删除与在途导出隔离**：导出开始时为本次结果集在 `tmp/exports/<token>/` 建立
**硬链接快照**（`records/<uid>.prefix` 与 `blobs/<key>` 的硬链接，不复制数据块），
并在一个 SQLite 读事务内完成链接，使并发删除的提交等待快照建立。导出期间删除抓取，
已在途的导出仍完整包含被删记录并逐字节一致；导出结束（或客户端断连）后快照目录自动删除。

### 3.5 删除

```bash
DELETE /api/records/<uid 或 WARC-Record-ID>   # 删除单次抓取（支持尖括号/裸 URN）
DELETE /api/fetch/<ref>                       # 别名
DELETE /api/urls/<url>                        # 删除某网址的全部抓取
DELETE /api/urls?url=<url>                    # 同上（查询串形式）
DELETE /api/uploads/<request_id>              # 删除整个上传及其全部抓取
```

删除在一个 SQLite 事务内更新记录与正文引用计数；引用归零的内容寻址 blob 与记录前缀文件
立即解除链接（若存在在途导出硬链接，inode 由快照继续持有，导出结束后释放），随后执行
`VACUUM` 收缩 SQLite。返回删除计数与回收 blob 数。

**上传/删除交错时的一致性**：发布部件 + 提交回执（上传）与提交删除 + 解除文件链接（删除）
在存储层由同一把互斥锁串行化，且 blob 的“是否存在”判断与引用计数递增同处锁内。因此当
删除旧上传 A 与上传同正文的新文件 B 并发时，B 绝不会引用一个随后被 A 的删除解除链接的
blob：B 要么在任何删除提交前完成提交（A 的删除看到 B 新增的引用计数而不回收该 blob），
要么在其后发布自己的副本。已收到 200 回执的上传在任何并发交错下都能按请求号与网址导出
全部记录，解压后与原记录逐字节一致；`kill -9` 重启后亦然。`tools/verify.py` 的 T9b 会以
“请求号 a 上传 → 并发 DELETE a 与以 b 重传同一文件（DELETE 晚几毫秒）”重复数十轮并
在强停重启后复查。上传与删除的互斥只覆盖发布/提交/解除链接的短临界区，256 MiB 上传
（单条或 8192 条小记录）处理期间删除另一份无关上传实测 13–17 ms 返回。

### 3.6 运维与计量

```bash
GET /health          # {"ok":true,"status":"alive",...}
GET /api/stats       # uploads/records/urls/blobs、live_blob_bytes、
                     # record_prefix_bytes、sqlite_bytes、tmp_bytes、
                     # data_dir_apparent_bytes、data_dir_disk_bytes
GET /                # 端点清单
```

---

## 4. 存储与空间保证

卷内布局（`WARC_DATA_DIR=/data`）：

```
/data
├── warcarchive.sqlite3        # uploads 回执、records 元数据、blobs 引用计数（DELETE 日志 + FULL 同步）
├── blobs/<sha256>             # 内容寻址的 HTTP 正文：跨文件相同正文只存一份，refcount 管理
├── records/<uid>.prefix       # 原记录中“正文之前”的全部精确字节（WARC 头 + HTTP 头）
└── tmp/
    ├── incoming/              # 正在接收的上传假脱机
    ├── attempts/<uuid>/       # 校验暂存（成员解压 spool、prefix/body 部件），结束即删
    └── exports/<token>/       # 导出硬链接快照，结束即删
```

一条 response 记录可无损重建为：

```
records/<uid>.prefix  +  blobs/<body_sha256>  +  DB 中保存的原始 tail(CRLF 终止符)
```

因此导出的每个 gzip 成员解压后与上传时的原 WARC 记录**逐字节相同**（头部顺序、摘要头、
日期等全部保留），而最大的正文部分按 SHA-256 内容寻址去重。

空间性质：

- 拒绝的上传在任何元数据提交前只写 `tmp/attempts`，结束即 `rmtree`；`blobs/`、`records/`
  与数据库从不被失败上传修改。
- 删光全部引用后，数据卷只剩约几十 KiB 的 SQLite（已 `VACUUM`），
  实测 `du`/ apparent 占用远低于 **2 MiB**（即 `活字节×1.2 + 2MiB` 在活字节为 0 时的上限）。
- 部分删除时，共享 blob 仅在引用计数归零时删除；卷占用 ≈ 存活正文 + 头部前缀 + SQLite，
  1.2× 余量覆盖文件系统块与数据库开销。
- 所有大文件路径均为分块流式读写，额外内存为常数级（64–256 KiB 缓冲 + zlib 状态），
  不随记录长度增长（自检中两条约 17 MiB 正文的记录上传+导出，服务 RSS 仅小幅增长）。

### 崩溃一致性（强停重启）

上传处理顺序：请求体流式落到 `tmp/incoming` → 解析校验+暂存 → 原子 rename 发布部件 →
**单个 SQLite 事务提交回执**（`synchronous=FULL`）→ 才返回成功。启动时 `recover()`：

1. 清空 `tmp/`（未完成的 incoming/attempt/export 快照）；
2. 删除 `records/` 中数据库无对应 `uid` 的孤儿前缀；
3. 删除 `blobs/` 中数据库无引用计数行的孤儿正文。

所以 `kill -9` / 容器强杀后重启：**只有已收到成功回执的上传可见且可导出**；
在途/未回执请求号返回 404，且不会留下孤儿大文件。`tools/verify.py` 的 T12 会真实
`SIGKILL` 服务进程（含一个只发了一半的上传）后同卷重启验证这一点。

---

## 5. 随附样本

```
samples/
├── multi_fetch.warc.gz            # 6 条 response：3 个 URL，首页 3 次同正文抓取、
│                                  # page-a 2 次同正文、page-b 1 次；Record-ID 全唯一
├── multi_fetch.manifest.json      # 记录数、URL 计数、各成员压缩偏移、各正文长度
├── README.md
└── corrupt/
    ├── bad_version.warc.gz             # WARC/1.0
    ├── missing_record_id.warc.gz
    ├── missing_content_length.warc.gz
    ├── length_out_of_bounds.warc.gz    # Content-Length=1_000_000
    ├── truncated_record.warc.gz        # 块被截断（gzip 成员本身完好）
    ├── missing_tail_crlf.warc.gz       # 尾部 CRLFCRLF 被移除
    ├── corrupt_gzip_member.warc.gz      # 翻转 deflate 字节
    ├── truncated_gzip_member.warc.gz    # 压缩成员尾部被切
    ├── bad_digest.warc.gz               # 摘要与正文不符
    ├── duplicate_record_id.warc.gz      # 两成员共用 Record-ID，坏点偏移=271
    ├── bad_gzip_magic.warc.gz           # 非 gzip 字节
    └── manifest.json                    # 每个样本期望的 code 与 offset
```

样本由 `tools/make_samples.py` 用本包的构建器生成（确定性 gzip 头 mtime=0），
可随时重新生成。`tools/verify.py` 对每个损坏样本断言 HTTP 400、`code` 与 `offset`，
并在每次拒收后复查已有数据不变。

---

## 6. 目录结构

```
warcarchive/
  __init__.py
  config.py        # 环境变量配置（WARC_DATA_DIR / WARC_PORT / WARC_EXTRA_PORTS）
  warc.py          # 手工 gzip 多成员帧解析、WARC 记录校验、摘要解析、样本构建器
  multipart.py     # 流式 multipart/form-data 解析
  storage.py       # SQLite 元数据、内容寻址 blob、引用计数、删除/GC、导出硬链接快照、恢复
  export.py        # 流式重建 + 逐记录 gzip 成员压缩
  api.py           # ThreadingHTTPServer 路由、幂等编排、JSON/Chunked 响应
  server.py        # 入口、多端口监听、信号关闭
tools/
  make_samples.py  # 生成 samples/
  verify.py        # 122 项端到端自检（可对已运行服务或自拉起服务）
Dockerfile
docker-compose.yml
```

## 7. 本地开发与自检

```bash
python3 -m py_compile warcarchive/*.py tools/*.py
python3 tools/make_samples.py
python3 tools/verify.py            # 全量：功能/损坏/幂等/导出一致性/竞态/空间/kill-9
# 手动起服务后跑：
WARC_DATA_DIR=/tmp/warc-data python3 -m warcarchive.server &
python3 tools/verify.py --base-url http://127.0.0.1:8080
```

设计取舍：零第三方依赖使 Docker 构建无需联网装包、本地 Python 3.11 即可运行；
多线程 HTTP 服务 + 每请求独立 SQLite 连接 + 进程内上传串行锁，保证坏文件只产生 4xx，
任何单条记录/单个请求的异常都不会使进程退出。
