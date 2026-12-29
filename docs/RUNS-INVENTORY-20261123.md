# dataflow_runs 目录盘点（2026-11-23）

> 盘点对象：108（`prod-gpu-03`）上 `/mnt/data4/cleaning_data/dataflow_runs`
> 时间：2026-11-23，Asia/Shanghai（UTC+8）
> 方式：只读。`/mnt/data4` 是 NFS，此前曾变为只读，部分子目录仍有 I/O error。本次未写入、未删除、未改权限。
> 字节口径：未特别说明时，1 GB = 10^9 字节。目录「规模」优先用 `du -s --apparent-size`；`repos_tar_20261117` 因 NFS 读错误无法完整 du，改用 `convert_log.tsv` 的 `out_bytes` 合计。
> 训练文本量：来自各 run 的 `report.json` 字段 `content_bytes_out`（与目录总大小不同，目录里通常还含 `intermediate/`）。

---

## 1. 结论（先看这里）

**这个目录下的全部条目都属于本项目（dataflow / 用户 runke.zhong），没有发现他人目录。** 属主只有 `runke.zhong` 和 `runke.zhong.srv` 两种显示名（同一人；10-26/27 的产物多半是容器写入后在 NSS 里显示为 `.srv`），组均为 `986`。

可以按阶段分成五批：

1. **2026-10-26/27 基线交付**（builtin 扩展名表，commit `6ec324a`）：`full-20261026`、`active2026`、`report.md`、两份日志，外加 9 仓同步验收 `sync-pilot9-20261027-143254`。
2. **2026-11-05 语言识别迭代**（接入 go-enry）：四个 300 仓试跑 + 全量 `full-enry-20261105`。
3. **2026-11-10 验收与新数据摸底**：`full-enry-20261105-acceptance`（含对 `/mnt/data4/cleaning_data/repos` 的扫描）。
4. **2026-11-11/12 新规则全量**：`repo-metadata-20261111`、`pilot-rules-20261111`、`full-rules-20261111`。`full-enry-20261111` 是当天误开或中途放弃的全量，跑了约 1 分钟即停，没有 `repos.jsonl`。
5. **2026-11-17 repos 转换**：试跑转换 + 试跑清洗已完成；全量转换 `repos_tar_20261117` 在约 11,910/49,025 处因 NFS 只读中断。

**当前应作为「最新完整清洗产物」的是 `full-rules-20261111`（34.64 GB 文本，3,631,372 个文件，9,140 个仓库）。**  
`full-20261026`、`full-enry-20261105`、`full-rules-20261111` 按既有约定**不得覆盖**。

---

## 2. 总表

| 目录 / 文件 | 归属 | 日期（Asia/Shanghai） | 类型 | 规则版本 | 规模 | 状态 |
|---|---|---|---|---|---|---|
| `full-20261026` | 我们（基线） | 10-26 15:21 起，10-27 11:36 完成 | 全量清洗 | builtin 扩展名表，commit `6ec324a` | 目录 106.67 GB；文本 36.26 GB；9,331 仓 / 3,756,446 文件 | 完成。禁止覆盖 |
| `full-20261026.log` | 我们（基线） | 10-27 11:36 | 日志 | 同上 | 4.7 KB | 完成日志，末尾附 `report.json` |
| `active2026` | 我们（基线衍生） | 文件 10-27 13:02–13:13；目录 mtime 11-04 17:08 | 训练交付（年份切片） | 对 `full-20261026` 做 2026 年 + `num_files>=3` 筛选，再切 train/val | 目录 52.01 GB；文本 20.71 GB；5,302 仓 / 2,205,923 文件 | 完成。当时也写到 `/mnt/data2/.../active2026/` |
| `active2026-build.log` | 我们（基线衍生） | 10-27 13:13 | 日志 | 同上 | 1.3 KB | 完成 |
| `report.md` | 我们（基线交付报告） | 10-27 13:43 | 文档 | 描述 `full-20261026` + `active2026` | 14.6 KB | 完成。文内路径写的是当时的 `/mnt/data2/.../dataflow_runs/` |
| `sync-pilot9-20261027-143254` | 我们（早期验收） | 10-27 14:41–14:43 | 试跑（9 仓） | 当时管线 + inventory 校验；非 enry | 目录 139.7 MB；文本 37.7 MB；9 仓 / 2,581 文件 | 完成。已被后续试跑取代 |
| `pilot-builtin-20261105` | 我们（enry 对照） | 11-05 09:18–09:24 | 试跑（300 tar） | builtin，对照基线 | 目录 3.94 GB；文本 0.907 GB；267 仓 / 103,338 文件 | 完成。已被全量 enry 取代 |
| `pilot-enry-20261105` | 我们（enry 对照） | 11-05 09:18–09:44 | 试跑（300 tar） | go-enry CLI | 目录 3.96 GB；文本 0.913 GB；267 仓 / 103,393 文件 | 完成。CLI 较慢（1551 s） |
| `pilot-enry-opt-20261105` | 我们（enry-server 优化） | 11-05 14:50–14:56 | 试跑（300 tar） | enry-server 中间版 | 目录 3.96 GB；文本 0.913 GB；267 仓 / 103,392 文件 | 完成。与 CLI 差 1 个文件，被 opt2 取代 |
| `pilot-enry-opt2-20261105` | 我们（enry-server 定稿试跑） | 11-05 14:58–15:04 | 试跑（300 tar） | enry-server，结果与 CLI 一致 | 目录 3.96 GB；文本 0.913 GB；267 仓 / 103,393 文件 | 完成。随后用于全量 |
| `full-enry-20261105` | 我们（enry 全量） | 11-05 15:05–18:19；`CODE_COMMIT.txt` 补于 11-10 10:13 | 全量清洗 | go-enry（enry-server），后记录为 commit `3d01d14`；配置 `configs/full-enry.yaml` | 目录 168.25 GB；文本 36.60 GB；9,110 仓 / 3,760,604 文件 | 完成。禁止覆盖 |
| `full-enry-20261105-acceptance` | 我们（验收） | 11-10 10:11–17:11 | 验收 / 分析 | 对比 baseline vs enry；另扫新数据 `repos/` | 4.10 MB（无语料） | 完成。结论：unknown 10.26%→1.49%；抽检 35/36 正确 |
| `full-enry-20261111` | 我们（放弃的全量） | 11-11 09:34–09:35 | 全量清洗（未完成） | 与 enry 全量同类（有 `inputs.json`，无 report） | 目录 0.60 GB；275 个 shard；无 `repos.jsonl` | **中断**。manifest `state=cleaning`，约 1 分钟后停下 |
| `repo-metadata-20261111` | 我们（元数据） | 11-11 13:43 | 元数据 | 供 11-11 规则按 stars 选去重代表 | 1.72 MB；53,558 条（含表头共 53,559 行） | 完成。只有 stars，forks / created_at / license 为空 |
| `pilot-rules-20261111` | 我们（新规则试跑） | 11-11 13:51 前后（目录 mtime） | 试跑（300 tar） | 11-11 规则，镜像 `dataflow:rules-20261111`，代码指纹与 `747bad0` 一批 | 目录 4.01 GB；文本 0.938 GB；268 仓 / 104,101 文件 | 完成 |
| `full-rules-20261111` | 我们（现行全量） | 11-12 09:05–13:20 | 全量清洗 | 11-11 规则；配置 `configs/full-rules-20261111.yaml`；镜像 `dataflow:rules-20261111` | 目录 167.99 GB；文本 34.64 GB；9,140 仓 / 3,631,372 文件 | 完成。禁止覆盖。现行完整产物 |
| `repos_tar_pilot_20261117` | 我们（转换试跑） | 11-17 16:54–16:55 | 格式转换 | `bundle_to_tar.py`：`repos/` bundle → `*_HEAD.tar.gz` | 目录 1.48 GB；300/300 成功 | 完成 |
| `pilot-repos-20261117` | 我们（新数据清洗试跑） | 11-17 16:58–17:01 | 试跑（300 tar） | 11-11 规则，输入是上一行的转换结果 | 目录 1.30 GB；文本 0.303 GB；298 仓 / 36,887 文件 | 完成 |
| `repos_tar_20261117` | 我们（全量转换，中断） | 11-17 17:24 起，日志停于 18:06 | 格式转换 | `bundle_to_tar.py --only-new`，目标 49,025 个新仓库 | 产出约 60.89 GB（`out_bytes`）；日志 11,905 成功 / 5 失败；find 到 11,909 个 tar（部分目录 I/O error） | **中断**（NFS 只读）。勿删，待存储可写后按 `--only-new` 续跑；先核验 I/O error 目录 |

输入源说明：10-26 至 11-12 的清洗（含各 pilot，除 `pilot-repos`）都读 `/mnt/data4/cleaning_data/github_downloads` 的 10,034 个 `*_HEAD.tar.gz`。`pilot-repos` 和两个 `repos_tar_*` 读的是 `/mnt/data4/cleaning_data/repos` 里的 git bundle。

---

## 3. 版本演进

```
github_downloads（10,034 个 HEAD tar，采集 2026-10-19–10-25，压缩包 162.7 GiB / 174.70 GB）
    │
    ├─ 10-27 14:43  sync-pilot9（9 仓 inventory 验收，已过时）
    │
    ├─ 10-26/27     full-20261026          ← 基线全量（builtin，36.26 GB）
    │                 └─ 后置切片 → active2026（20.71 GB，train/val + parquet）
    │
    ├─ 11-05 上午   pilot-builtin  vs  pilot-enry（300 仓，量化 unknown）
    ├─ 11-05 下午   pilot-enry-opt → opt2（enry-server，速度从 1551 s 降到 ~368 s，结果与 CLI 一致）
    ├─ 11-05 15:05–18:19
    │               full-enry-20261105     ← enry 全量（36.60 GB；unknown 10.26%→1.49%）
    ├─ 11-10        full-enry-20261105-acceptance（抽检 + 仓库差 + 新数据 repos/ 摸底）
    │
    ├─ 11-11 09:34  full-enry-20261111     ← 放弃，约 1 分钟
    ├─ 11-11 13:43  repo-metadata-20261111（53,558 条 stars）
    ├─ 11-11        pilot-rules-20261111（300 仓验证新规则）
    ├─ 11-12 09:05–13:20
    │               full-rules-20261111    ← 现行全量（34.64 GB）
    │
    └─ 11-17        repos/（53,558 bundle，约 459 GB）
                      ├─ repos_tar_pilot_20261117（300 仓转换，完成）
                      ├─ pilot-repos-20261117（新规则清洗试跑，完成）
                      └─ repos_tar_20261117（只转 49,025 个新仓，NFS 中断，约 24%）
```

108 上目前可见的相关镜像：

- `dataflow:rules-20261111`（743 MB，约 12 天前）—— 11-11 规则与 11-17 试跑使用
- `dataflow:latest`（742 MB，约 2 周前）—— 多半是 enry-server 时期的标签，未在本次各 run 目录里写成快照
- `dataflow:pre-enryserver-20261105`（727 MB）—— enry-server 接入前的备份标签

`full-20261026` 的镜像标签目录里没有记录，只知道代码 commit 是 `6ec324a`（当前 git 历史里查不到该哈希，见 `HANDOFF-20261104.md`）。

---

## 4. 全量版本的关键指标对比

数字来自各目录的 `report.json`；`unknown` 的文件级占比来自验收日志 `accept.log`；11-11 与 11-05 的分语言字节来自 `docs/DATA-github_downloads-20261117.md`（对 `repos.jsonl` 的统计，比 `report.json` 的 top-12 更完整）。

| 指标 | `full-20261026` 基线 | `full-enry-20261105` | `full-rules-20261111` |
|---|---:|---:|---:|
| 完成时间 | 2026-10-27 11:36 | 2026-11-05 18:19 | 2026-11-12 13:20 |
| 耗时 | 10,749.8 s（2 h 59 m），16 workers | 11,669.5 s（3 h 14 m），16 workers | 15,296.8 s（4 h 15 m），16 workers |
| 输入 tar | 10,034 见 / 10,034 处理 / 742 损坏 / 1 整仓丢弃 | 同左 | 同左 |
| 输出仓库 | 9,331（含空行；去空后内容仓 9,111） | 9,110（另空仓 181，不再写空行） | 9,140（另空仓 151） |
| 输出文件 | 3,756,446 | 3,760,604 | 3,631,372 |
| `content_bytes_out` | 36,261,450,305（36.26 GB） | 36,600,427,026（36.60 GB） | 34,638,217,961（34.64 GB） |
| `repos.jsonl` 文件大小 | 38,950,015,994 | 39,320,338,243 | 36,739,284,934 |
| 目录表观大小 | 106.67 GB（含中间文件 67.7 GB） | 168.25 GB（含中间文件约 129 GB） | 167.99 GB（含中间文件约 131 GB） |
| 语言种类 | 74 | 445 | 445 |
| unknown 字节占比 | **10.26%** | **1.49%**（0.546 GB） | **1.61%**（0.553 GB / 98,660 文件） |
| unknown 文件占比 | 11.72% | 2.61% | —（报告未单列文件占比） |
| 解包后进入语言识别 | 5,110,914 | 6,047,042 | 6,047,042（与 11-05 相同） |
| 质量过滤丢掉 | 437,673（其中 low_alpha 160,376） | 600,552（low_alpha 267,410） | 558,624（low_alpha 226,270） |
| 精确去重 | 916,179 | 892,580 | 896,812（7.45 GB） |
| 近重复 | 783,500 | 785,180 | 762,786（真实 Jaccard 复核，阈值 0.7） |
| 去重占质量后文件 | 约 36.4%（精确 19.6% + 近重 16.8%，见 `report.md`） | 30.85%（1,677,760 / 5,438,364） | 30.28%（1,659,598 / 5,480,257） |
| 格式字节预算 | 无 | 无 | 仅 JSON 触顶：丢掉 154,177 文件 / 2.061 GB；HTML / JS / XML 未触顶 |
| 大仓降采样（>1.5 GiB 留 50%） | 无 | 无（只统计到 1 个超阈值仓） | 1 个仓，丢掉 35,110 文件 |
| 去重代表策略 | 输入路径排序 + sha1 | 同左 | stars > forks > 宽松许可证 > 最早创建时间 > 路径 + sha1（元数据里实际只有 stars；匹配到 4,527 仓） |
| 年份限制 | 清洗阶段无；后置切片进 `active2026` | 无 | 无 |
| PII / license | 关 | 关 | 关 |

规则差异（相对上一列的实质变化）：

- **10-26 → 11-05：** 语言检测从内置扩展名表换成 go-enry。清洗其它口径基本不动。仓库数从 9,331 降到 9,110，主要是新代码不再写空仓（验收：181 个缺失路径里 172 个基线里已经是空仓，9 个被全局去重拿掉）。unknown 从 10.26% 降到 1.49%，语言种类 74→445。抽检 36 个文件，35 个标签正确，1 个已知误判（`.pl` Perl 标成 Prolog）。
- **11-05 → 11-11：** 质量过滤改用 Unicode alpha（中文也算字母）；notebook 改为质量过滤前先剥 outputs（42 个无法解析，多于基线的 7 个）；近重复在 MinHash/LSH 之后用真实 Jaccard 复核；代表改按 stars 等；XML/HTML/JSON/JS 各 2e9 字节预算；>1.5 GiB 仓留 50%。代码语言字节变化都在 ±1.5% 以内。Markdown +6.3%、Text +17.1%，主要是 Unicode 规则多留下中文文档。JSON 少 2.87 GB，几乎全是 2 GB 配额。总体文本从 36.60 GB 降到 34.64 GB。

补充两点，避免误读 `report.json`：

1. `full-20261026` 的 `stages.dedup.dropped` 写成了 916,179，但 `reasons` 里精确 + 近重是 1,699,679。应以 reasons 和 `files_out` 为准，与 `report.md` 一致。`dedup.kept`（3,754,935）和 `files_out`（3,756,446）差 1,511，旧账本有小不一致。
2. 11-05 起解包 `seen/kept` 明显大于 10-26（6,047,042 vs 5,110,914），原因字段也从 `binary` 改名为 `binary_null_byte`，并多了 `repo_exceeds_max_files`。这是代码/计数口径变化，不是输入 tar 变了。11-05 与 11-11 的解包计数完全相同。

`active2026` 不是一次独立清洗，而是对基线全量做后置筛选：`last_activity_year==2026` 且 `num_files>=3`，得到 5,302 仓、2,205,923 文件、20.71 GB；再按仓库切成 train 5,279 / val 23，并写出与 stack-v3-train 同构的 parquet（7.60 GB）。unknown 文件占比 8.8%（193,377）。验收时按同一规则重算 enry 全量，得到 5,337 仓（丢失 6、新增 41、交集 5,296）。**如果要用 enry 或 11-11 规则做新的 2026 切片，需要另写目录，不要覆盖现有 `active2026`。**

---

## 5. 各目录说明

### 5.1 `full-20261026`（基线全量，禁止覆盖）

- 属主 `runke.zhong.srv`。布局：`repos.jsonl`、`report.json`、`manifest.json`、`intermediate/{repos,signatures}.ndjson`。
- 输入：`github_downloads` 10,034 个 tar；742 个 `ReadError`；1 个仓因文件数超过 100 万整仓丢弃。
- 漏斗（文件）：解包 6,505,009 → 5,110,914；语言丢掉无法解码 7,082；质量丢掉 437,673；notebook 丢掉 7；去重 reasons 合计 1,699,679；输出 3,756,446 文件 / 36.26 GB。
- top 语言字节：Markdown 15.31%，TypeScript 13.48%，JSON 12.08%，Python 11.28%，**unknown 10.26%**，Rust 6.92%。只有 12 种进入 top 表，语言种类实测 74。

### 5.2 `active2026` 与 `report.md`

- `active2026/` 仅 4 个文件：`repos.jsonl`（22.21 GB）、`ds_v1.train.jsonl`（22.16 GB）、`ds_v1.val.jsonl`（45.1 MB）、`ds_v1.train.parquet`（7.60 GB）。没有 `report.json`。
- `active2026-build.log` 和根目录 `report.md` 是 10-27 的交付说明。`report.md` 标题仍写数据在 `/mnt/data2/reexen_datasets/llm_training/dataflow_runs/`，与当前这份副本并存。

### 5.3 `sync-pilot9-20261027-143254`

- 9 个 tar，用 inventory `pilot-first10.inventory.jsonl`（排除 1 个），2 workers，2 秒跑完。
- 输入仍是 `github_downloads`。unknown 仍有 6.62%。属于代码同步 / 验收试跑，不是语料交付。

### 5.4 11-05 四个 300 仓试跑

同一批 300 个 `github_downloads` tar（30 个损坏，270 个有效），8 workers。

| 试跑 | 耗时 | 文件 / 字节 | unknown | 说明 |
|---|---:|---|---|---|
| `pilot-builtin-20261105` | 382.2 s | 103,338 / 0.907 GB | 15.88% | 扩展名表对照 |
| `pilot-enry-20261105` | 1,551.3 s | 103,393 / 0.913 GB | 未进 top-12（最低档 1.65%） | go-enry CLI，正确但慢 |
| `pilot-enry-opt-20261105` | 395.8 s | 103,392 / 0.913 GB | 同左 | enry-server 中间版，差 1 个文件 |
| `pilot-enry-opt2-20261105` | 367.7 s | 103,393 / 0.913 GB | 同左 | 与 CLI 字节和文件数完全一致；代码指纹与随后的全量 enry 相同（`96b1ab59…`） |

### 5.5 `full-enry-20261105`（enry 全量，禁止覆盖）

- 属主 `runke.zhong`。比基线多 `inputs.json`、`CODE_COMMIT.txt`、`intermediate/shards/`（以及 `repos.ndjson` 60.71 GB、`signatures.ndjson` 7.19 GB）。
- `CODE_COMMIT.txt` 记：源码后来本地提交为 `3d01d144069191beda8bf1d7dad48f4a5eeb1314`，对应 Dockerfile / enry-server / `languages.py` / `configs/full-enry.yaml`。
- 输出 9,110 仓、3,760,604 文件、36.60 GB。unknown 字节 1.49%、文件 2.61%，445 种语言。
- 去重策略仍是 `first_in_sorted_input_path_then_sha1`。

### 5.6 `full-enry-20261105-acceptance`

验收产物，不是又一次清洗。主要结论见 `verdict.md`、`repo_gap_summary.md`、`accept.log`：

- enry：9,110 仓、3,760,604 文件、445 种语言，unknown 字节 0.0149 / 文件 0.0261。
- 基线：9,331 仓、3,756,446 文件、74 种语言，unknown 字节 0.1026 / 文件 0.1172。
- 内容仓差：基线 9,111 vs enry 9,110，交集 9,102；丢失 9 / 新增 8。
- `new-data/`：对比旧 tar 与新目录 `repos/`。新数据 53,558 仓、427.48 GiB；overlap `both=4,525`，`only_new=49,033`，`only_old=5,509`。这是 11-17 转换的背景。

### 5.7 `full-enry-20261111`（放弃）

只有 `inputs.json`、`manifest.json`（`state=cleaning`）、`.lock`、275 个 shard。无 `report.json` / `repos.jsonl`。目录 0.60 GB。时间窗口只有 11-11 09:34–09:35，随后同日才开始 `pilot-rules` 和次日的 `full-rules`。应视为一次未完成的重跑残留。

### 5.8 `repo-metadata-20261111`

单文件 `repo_metadata.tsv`，表头 `repo_path stars forks created_at license`，53,558 条。`full-rules` 用它选代表：匹配 4,527 仓，全部只有 stars，没有 forks / 创建时间 / 许可证。`pilot-repos` 则改用转换目录里那份 300 行的元数据（300/300 匹配到 stars）。

### 5.9 `pilot-rules-20261111` 与 `full-rules-20261111`（现行全量，禁止覆盖）

试跑 300 tar、8 workers、408.7 s，输出 268 仓 / 104,101 文件 / 0.938 GB，预算未触顶，降采样 0。低字母占比从 builtin 试跑的 2,772、enry 试跑的 2,774 降到 2,342，已能看到 Unicode alpha 的效果。

全量布局：`repos.jsonl` 36.74 GB、`report.json`、`manifest.json`、`inputs.json`、`intermediate/{shards,repos.ndjson 61.66 GB,index.ndjson 0.34 GB,signatures.ndjson 7.24 GB}`。shard 10,034 个。11-12 09:05 启动，13:20 结束。

漏斗见 `docs/FUNNEL-full-rules-20261111.md`：解压后常规文件 289.31 GB → 最终 34.64 GB。丢掉的大头是 >5 MB（115.77 GB）和二进制空字节（97.40 GB），不是去重。

近重复复核（`report.json.near_dup`）：阈值 0.7，方法 `exact`（真实 Jaccard）；LSH 候选对 154,189,873，预过滤后 103,817,035，实际校验 14,253,245 对，接受 762,786，拒绝 13,490,459。

### 5.10 11-17 转换与新数据试跑

`repos_tar_pilot_20261117`：300/300 成功（297 bundle + 2 `.git.tar` + 1 `.dir.tar`），输入 2.95 GB，输出 1.48 GB。`convert_log.tsv` 301 行（含表头）。

`pilot-repos-20261117`：读上述 300 个 tar，11-11 规则，165.7 s。输出 298 仓 / 36,887 文件 / 0.303 GB。保留率（最终 / 解压后）12.2%，与 `pilot-rules` 的 12.8% 接近。这批仓库更小，且 **unknown 占 6.17%**（高于 `github_downloads` 的 enry 全量 1.49%），不能直接拿旧批次的 unknown 当新批次预期。解码失败 2,539，也明显高于旧 300 仓试跑的 70。

`repos_tar_20261117`：目标是 `--only-new` 的 49,025 个新仓库（`repo_metadata.tsv` 49,026 行含表头）。`convert_log.tsv` 停在 11,910 行：11,905 ok + 5 fail。失败全部是仓库名以 `.` 结尾、`bundle_to_tar.py` 找不到路径的已知 bug（例如 `Snake_Game.`、`W.A.Y.N.E.`）。最后一行成功记录是 `LivingFramework/LivingFramework.github.io`。日志 mtime 11-17 18:06。`find` 计到 11,909 个 `*_HEAD.tar.gz`，并对若干用户目录报 Input/output error（`Yasen03`、`Ismantic`、`ornith-ai` 等），说明中断后仍有损坏或不可读的目录项，续跑前要先核对。产出字节合计 60,891,606,898（约 60.89 GB）。原先估算全部 49,025 仓约 206 GB。

---

## 6. 清理建议（只建议，不要删）

以下都不自动删除，需你确认后再动手。三份全量清洗目录和 `active2026` 建议继续保留。

| 对象 | 大约占用 | 建议 | 理由 |
|---|---:|---|---|
| `full-20261026/intermediate/` | 约 67.7 GB | 可删，但先确认不再用 `--resume` 或重做该 run 的去重 | `report.md` 当时已标明可清理；删了不影响已完成的 `repos.jsonl` |
| `full-enry-20261105/intermediate/` | 约 129 GB | 同上，更谨慎 | 这是 enry 对照基线，中间文件大 |
| `full-rules-20261111/intermediate/` | 约 131 GB（文档里常说的「123 GB 中间文件」） | 同上，更谨慎 | 现行全量；若还要分析近重复 / 续跑，先留着 |
| 四个 11-05 试跑 + `pilot-rules-20261111` + `pilot-repos-20261117` | 合计约 21 GB | 可压缩或移到冷目录，不必先删 | 已被对应全量或报告取代，但保留便于核对指纹和漏斗 |
| `sync-pilot9-20261027-143254` | 0.14 GB | 可删或归档 | 早期 9 仓验收，已被后来试跑取代 |
| `full-enry-20261111` | 0.60 GB | **最适合先清理的残留**，仍建议确认后再删 | 未完成全量，无 `repos.jsonl`，已被 `full-rules-20261111` 取代 |
| `full-enry-20261105-acceptance` | 4.1 MB | 留 | 验收与新数据对比的依据 |
| `repo-metadata-20261111` | 1.7 MB | 留 | 11-11 去重代表仍依赖它 |
| `repos_tar_pilot_20261117` | 1.48 GB | 留 | 试跑输入，体积小 |
| `repos_tar_20261117` | 约 60.89 GB（不完整） | **不要删** | 待 NFS 可写后续跑；先检查 I/O error 目录和 5 个尾点仓库名 |
| `active2026` / `full-*/repos.jsonl` / 三份全量根目录 | — | **不要删、不要覆盖** | 交付与对照基线 |

各完成 run 根下还留有空的 `.lock` 文件，无功能影响，可忽略。

---

## 7. 尚未关闭的相关事项

- `/mnt/data4` NFS 只读与 I/O error：续跑转换前需要先修存储。部分 `repos_tar_20261117` 子目录现在 `find` 就会报 Input/output error。
- 转换续跑：`--only-new` 可跳过已有成品，但要先核对 I/O error 的目录是否完整；并修复仓库名以 `.` 结尾导致的 5 个失败。
- 合并清洗（`github_downloads` + 新转换结果一起去重）仍等你确认，不能开跑，也不能覆盖 `full-rules-20261111`。
- 本文件只盘点、不提交 git。

---

## 8. 主要依据

- 108 目录：`/mnt/data4/cleaning_data/dataflow_runs/` 下各 `report.json`、`manifest.json`、`CODE_COMMIT.txt`、日志、`convert_log.tsv`、`du -s --apparent-size`（2026-11-23 只读采集）。
- 同目录 `report.md`、`full-enry-20261105-acceptance/{verdict.md,repo_gap_summary.md,accept.log,new-data/README.txt}`。
- 本地文档：`docs/HANDOFF-20261104.md`、`docs/FUNNEL-full-rules-20261111.md`、`docs/DATA-github_downloads-20261117.md`、`docs/PILOT-repos-20261117.md`。
- 仓库数对照（§9）：三个全量 `repos.jsonl` 的路径/文件数清单，以及 `/mnt/data3/runke.zhong/dataflow_prep_20261111/funnel/` 里 `full-rules-20261111` 的 `shard_repo_stats.jsonl`、`post_quality.jsonl`、`final_files.jsonl`（2026-11-23 只读）。

---

## 9. 为什么 11-11 只有 9,140 个仓库，10-26 却有 9,331？

> 结论先说：**不是丢掉了 191 个有内容的仓库。**  
> `9,331 − 9,140 = 191` 里，大部分是口径差异（空仓不再写入、以及 40 行重复空行）。按「至少 1 个输出文件」的同一口径，内容仓其实从 **9,111 增到 9,140（+29）**。  
> 真正从 10-26 消失的内容仓只有 **40 个**，几乎全是去重代表换了人（stars 更高的兄弟仓胜出），文本大约 59.5 MB，且其中绝大部分已经留在胜出仓里；相对 36.26 GB 基线可以忽略。  
> 年份过滤、unknown 语言过滤、notebook 剥离、大仓降采样，都没有整仓抹掉任何一个仓库。字节预算只整仓去掉 1 个只有 1 个 JSON 文件的仓库（约 3 KB）。

### 9.1 三种「仓库数」口径不一样

| 口径 | `full-20261026` | `full-enry-20261105` | `full-rules-20261111` |
|---|---:|---:|---:|
| `repos.jsonl` 行数（report 里的 `repos_out`） | **9,331** | **9,110** | **9,140** |
| 唯一 `repo_path` | 9,291 | 9,110 | 9,140 |
| 其中多出来的重复行 | **40**（都是空仓重复写了两行） | 0 | 0 |
| `num_files = 0` 的行 | 220 | 0 | 0 |
| 唯一、且最终至少 1 个文件 | **9,111** | **9,110** | **9,140** |
| 唯一、但最终是空仓（仍写入） | **180** | 0（新代码不写空仓，记在 `repos_empty_after_filter`） | 0（`repos_empty_after_filter=151`） |

10-26 的代码会把过滤后为空的仓库也写成一行；11-05 / 11-11 不再写。10-26 还有 40 个空仓被写了两遍，所以行数会再虚高 40。

三个全量的输入相同：都是 `github_downloads` 的 10,034 个 tar，742 个损坏，1 个 `beak2825/epstein-files-archive` 因超过 100 万文件整仓丢弃。11-11 的全部 9,140 个输出仓，在 10-26 的唯一路径集合里都能找到（没有新路径）。

行数差的分解：

```
9,331 − 9,140 = 191
               = 220 行空仓（含 40 行重复）
               + 40 个有内容、11-11 不再作为代表的仓
               − 69 个在 10-26 是空仓、11-11 却有了文件的仓
```

内容仓：`9,111 − 40 + 69 = 9,140`。

### 9.2 三个全量内容仓的韦恩图

| 集合 | 仓库数 | 说明 |
|---|---:|---|
| 三者都有 | 9,068 | 稳定留下的主体 |
| 只在 10-26 | 6 | 去重代表在 enry 阶段就换成了兄弟仓，11-11 也没换回来 |
| 只在 11-05 | 3 | enry 用路径排序选了兄弟仓；11-11 因 stars 改回 10-26 那边 |
| 只在 11-11 | 64 | 主要是 stars 代表替换（从 10-26/enry 的兄弟仓手里接过内容），外加 Unicode 质量规则救回的空仓 |
| 10-26 ∩ enry，不在 11-11 | 34 | 几乎全是 11-11 按 stars 换了代表 |
| 10-26 ∩ 11-11，不在 enry | 3 | `microsoft/skills`、`joeseesun/qiaomu-anything-to-notebooklm`、`spoto-team/openclaw-minimax-guide`（stars 把代表改回 10-26） |
| enry ∩ 11-11，不在 10-26 | 5 | enry 换代表后，11-11 继续留在新代表上 |

### 9.3 相对 10-26：丢掉的 40 个内容仓，都在哪一层没了？

这 40 个仓在 11-11 的质量过滤之后都还有文件，不是解包、语言、notebook 或质量把它们掏空的。年份过滤本来就没开。

| 原因 | 仓库数 | 10-26 文件数 | 说明 |
|---|---:|---:|---|
| 去重：精确 + 近重混合（代表给了别的仓） | 36 | 7,316 | 绝大多数。常见是同用户或改名后的兄弟仓，按 stars 胜出 |
| 去重：全部是精确重复 | 3 | 23 | 例如 `miaoxworld/ClawdBotInstaller` → `miaoxworld/OpenClawInstaller`（3,407 stars） |
| JSON 2 GB 字节预算整仓去掉 | 1 | 1 | `igorbabko/zed-setup`，只剩 1 个 JSON，约 3 KB |
| **合计** | **40** | **7,340** | 10-26 文本合计约 **59.5 MB**（个别小仓字节扫描为 0，这是下限；量级不变） |

这 40 个仓在 11-11 去重前的内容合计约几百 MB，但其中约 85% 的精确重复已经作为别的仓的文件留下来。真正没有出现在 11-11 最终结果里的，主要是近重复被合并掉的那一部分，加上上面那 1 个 JSON。

典型换代表（败者 → 胜者 / 胜者 stars）：

- `pszymkowiak/rtk`（603 文件）→ `rtk-ai/rtk`（85,523 stars）
- `saturndec/waoowaoo`（1,266 文件）→ `waooAI/waoowaoo`（14,780 stars）
- `luckyyyyy/JXQY-WEB`（788）→ `luckyyyyy/miu2d`（490 stars）
- `supabitapp/supacode-sh`（610）→ `supabitapp/supacode`（2,400 stars）
- `avifenesh/awesome-slash`（338）→ `avifenesh/agentsys`（从 enry 起就换了，11-11 保持）

在 127 个「11-11 质量后有文件、最终却缺席」的仓里（比这 40 个多，因为还包括 10-26 里本来就是空仓的），只要比得了 stars，**胜出仓的 stars 从不低于败者**（71 个明确更高，0 个更低，其余缺元数据）。65 个最高频接收者是同一 GitHub 用户下的兄弟仓。

大仓降采样只打到 1 个仓、丢掉 35,110 个文件，但该仓仍保留 50%，所以不会从仓库名单里消失。notebook 剥离没有让任何一个仓在这一阶段变成 0 文件。语言阶段没有做 unknown 过滤，只丢掉无法解码的文件；因此整仓消失的只有 1 个本来就空的仓（`eyosithug1/-Os-Documentation`，2 个无法解码文件，10-26 / enry 里也是空的）。

### 9.4 反向：11-11 有、10-26 没有的 69 个仓

全部 69 个在 10-26 的 `repos.jsonl` 里都出现过，只是当时 `num_files=0`。11-11 输出合计 **7,810 个文件、73.57 MB**。没有全新路径。

它们的来源，和 11-05 对照后可以分成两类（数字按「相对 enry」的 67 个新仓计，再叠上与 10-26 的关系）：

1. **去重代表对调（约 34–40 个，体积的大头）**  
   10-26 / enry 把内容写在兄弟仓上，11-11 因 stars 把代表改过来。例如 `rtk-ai/rtk` 8.77 MB、`supabitapp/supacode` 6.70 MB、`microsoft/skills` 15.01 MB（enry 曾把代表给 `microsoft/agent-skills`，11-11 因 3,172 stars 改回去）。
2. **Unicode 字母占比规则救回来的空仓（33 个）**  
   这些仓在 10-26 和 enry 里都是空的，11-11 质量过滤后留下了文件，合计 **249 个文件、12.04 MB**。典型是中文或非 ASCII 文档，旧的 ASCII alpha 规则会当成 `low_alpha_ratio` 丢掉。例子：`jusi-aalto/stata-accounting-research`（115 文件、8.79 MB）、`fuatkina/Veri-Analizi-Okulu_HSB-Modulu_Yapay-Zeka_2025-2026`（2 文件、1.60 MB）、`zgwl/chinese-buy-us-stock-guide`、以及验收里出现过的 `SAMPA-ASA/iran-resolvers`（旧规则 3 个文件全部 low_alpha，11-11 留下 1 个文件）。

另外 111 个在 10-26 就是空仓的路径，11-11 仍然没有输出（不写入）。其中 24 个在 11-11 解包/语言/质量之后就已经是 0 文件（解包 17，另加整仓超限的 epstein，合计 unpack 18；质量 6；无法解码 1），与 10-26 / enry 一致，不是新规则误伤。

### 9.5 为什么 enry 是 9,110，反而比 11-11 的 9,140 少 30 个？

内容仓：`9,110 → 9,140`，净增 30 = 67 个进入 − 37 个离开。

离开的 37 个：33 个精确+近重混合、3 个全部精确重复、1 个 JSON 预算（`igorbabko/zed-setup`）。37 个里有 34 个的精确重复接收者，正好就是这 67 个新仓之一（stars 换代表）。其余 3 个的接收者本来就在两个版本里（或那个 3 KB JSON 被预算丢掉）。

进入的 67 个：34 个是上述换代表的胜者（约 67.1 MB），33 个是上一小节的 Unicode 救回（12.04 MB，合计 79.15 MB）。

和 10-26 相比，enry 自己也做过一轮路径排序的代表对调（9 出 8 进，净少 1 个：`SamuraiJack96/ScamFilter` 的文件进了已经存在的 `SamuraiJack96/RugPull`）。11-11 用 stars 把其中 3 对改回 10-26 的一边（`microsoft/skills`、`joeseesun/qiaomu-anything-to-notebooklm`、`spoto-team/openclaw-minimax-guide`），另外 5 对维持 enry 的新代表（如 `avifenesh/agentsys`、`nanxiangxi/0qssh`）。

### 9.6 对训练文本量的影响

- 10-26 → 11-11 看起来少了 191 个「仓库」，内容仓其实多了 29 个。
- 换代表几乎不减少语料，只是把同一份（或近重）文件记在 stars 更高的仓名下。
- 40 个「丢掉」的仓在 10-26 里大约只有 59.5 MB（约 0.16%）；69 个「新增」的仓在 11-11 里是 73.57 MB。两边都远小于 34.64 GB 的最终文本。
- 11-11 比 enry 少 1.96 GB，主因是 JSON 2 GB 配额和近重/降采样，不是仓库名单缩短。

