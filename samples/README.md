# WARC 样本语料

由 `../tools/make_samples.py` 生成（仅用标准库），可随时重新生成：

```bash
python3 tools/make_samples.py
```

- `multi_fetch.warc.gz`：6 条 `response` 记录、每条记录一个 gzip 成员。
  - `http://example.com/` 被抓取 3 次，HTTP 正文完全相同（仅 Date / X-Fetch-Seq 等头不同），
    用于验证正文内容寻址去重；
  - `http://example.com/page-a` 抓取 2 次、正文相同；
  - `http://example.com/page-b` 抓取 1 次。
  - `multi_fetch.manifest.json` 记录各成员的压缩起始偏移、URL 计数与正文长度。
- `corrupt/`：11 个损坏样本，每个对应任务列出的一类拒收条件；
  `corrupt/manifest.json` 给出每个样本期望的错误 `code` 与压缩字节 `offset`
  （`duplicate_record_id.warc.gz` 的坏点是第二个成员，偏移 271）。

服务端对这些样本的完整断言见 `../tools/verify.py`（T5）。
