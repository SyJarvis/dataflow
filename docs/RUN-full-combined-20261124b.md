# 合并清洗运行记录：full-combined-20261124b

github_downloads 与 repos 两批数据合并后统一清洗、跨批去重。规则沿用 `full-rules-20261111.yaml`（近重 Jaccard 0.7）。本次在 108 上运行，所有检查均为只读。时间一律为北京时间（UTC+8）。

## 1. 结论

- **成功跑完：** 2026-11-24 15:23:50 开始，22:58:47 结束，共 7 小时 35 分（`elapsed_sec` 27,283.8）。日志里没有 traceback 或 error，`report.json` 和 `repos.jsonl` 都已写出。容器带 `--rm`，跑完就删除了，退出码无法直接读取。不过最终报告已完整写出并打印到日志，可以判定为正常退出。
- **产出规模：** 57,298 个仓库，9,387,305 个文件，内容 83.24 GB（报告口径）。相比 `full-rules-20261111` 的 34.64 GB，约为 2.4 倍。
- **unknown 语言：** 字节占比 2.08%（旧版 1.61%）。新增的 repos 批次 unknown 偏高，为 2.45%。
- **去重：** 精确去重 3,312,078 个文件，近重复 2,185,947 个，共 5,498,025 个。

## 2. 运行环境

| 项 | 值 |
|---|---|
| 主机 | 108（prod-gpu-03） |
| 镜像 | `dataflow:rules-20261124`（427ef5b96862）= `rules-20261111` + `notebooks.py` 修复 |
| 配置 | `/home/runke.zhong/dataflow/configs/full-combined-20261124b.yaml`（Mac 同名文件一致，未提交） |
| 输入 | `/mnt/data3/runke.zhong/dataflow_runs/input-combined-20261124/`（59,059 个软链） |
| 输出 | `/mnt/data1/checkpoints/dataflow_runs/full-combined-20261124b/` |
| 日志 | `/home/runke.zhong/full-combined-20261124b.log` |
| 启动脚本 | `/home/runke.zhong/dataflow_prep_20261111/LAUNCH-combined-20261124b.sh` |
| 容器名 | `dataflow-full-combined-20261124b` |
| 指纹 | config `237387bfa6b587d3`；code `82da2eb8…f644`；repo_metadata `0b549740…9b9`（与 11-11 相同） |

启动命令（脚本里会先检查输出目录，已存在就拒绝运行）：

```bash
nohup setsid docker run --rm --name dataflow-full-combined-20261124b --user "$(id -u):$(id -g)" \
  -v /mnt/data4/cleaning_data:/mnt/data4/cleaning_data:ro \
  -v /mnt/data3/runke.zhong/dataflow_runs:/mnt/data3/runke.zhong/dataflow_runs:ro \
  -v /mnt/data1/checkpoints/dataflow_runs:/mnt/data1/checkpoints/dataflow_runs \
  -v /home/runke.zhong/dataflow/configs:/cfg:ro \
  dataflow:rules-20261124 run /cfg/full-combined-20261124b.yaml \
  > /home/runke.zhong/full-combined-20261124b.log 2>&1 < /dev/null &
```

### 2.1 配置与 full-rules-20261111.yaml 的差异

只改了以下几项，其余参数完全相同：workers 16、字节配额 2e9/格式、大仓降采样 1.5 GiB/50%、MinHash 256×5-gram、LSH 0.7、exact 复核、`repo_metadata_path` 不变。

```diff
+# 基于 full-rules-20261111.yaml：仅改 input_dir、output_dir、name …
-  input_dir: /mnt/data4/cleaning_data/github_downloads
+  input_dir: /mnt/data3/runke.zhong/dataflow_runs/input-combined-20261124
-  output_dir: /mnt/data4/cleaning_data/dataflow_runs
-  name: full-rules-20261111
+  output_dir: /mnt/data1/checkpoints/dataflow_runs
+  name: full-combined-20261124b
```

### 2.2 代码改动（Mac 与 108 同步，未提交）

1. **`src/dataflow/notebooks.py`**：notebook 序列化后，把落单的代理字符替换成 U+FFFD。
   - JSON 里的 `\udcca` 这类转义会被 `json.loads` 还原成落单的代理字符，之后按 UTF-8 写分片时报 `UnicodeEncodeError`。第一次运行 `full-combined-20261124` 就是因此在第 600 个归档处崩溃的，触发文件是 `repos_tar_20261117/269652/biomind_HEAD.tar.gz` 里的 `Notebook.ipynb`。
   - 改法：新增 `_LONE_SURROGATE = re.compile("[\ud800-\udfff]")`，序列化后执行 `return _LONE_SURROGATE.sub("\ufffd", out)`。成对的代理字符（比如 emoji）不受影响。
   - 旧文件备份在 `dataflow.bak-20261124/notebooks.py.pre-surrogate`。
2. **`scripts/bundle_to_tar.py`**：新增 `resolve_artifact()`。仓库目录名以 `.` 结尾、磁盘上找不到时，去掉末尾的点再找一次。旧文件备份在 `dataflow.bak-20261124/bundle_to_tar.py.pre-trailingdot`。
3. **镜像构建：** 在 `rules-20261111` 上只覆盖 `notebooks.py`（Dockerfile 在 `~/dataflow_prep_20261111/image-rules-20261124/`），所以 Python 依赖和 enry 都和旧镜像一致。镜像里的源码和 108 上的 `src/dataflow/*.py` 逐个比过 MD5，完全一致。
4. **回归验证：** `smoke-20261124b` 用 22 个归档冒烟（含 biomind），返回 0。`Notebook.ipynb` 被保留，里面出现 1 个 U+FFFD。

## 3. 输入

| 来源 | 归档数 | 压缩字节 | 说明 |
|---|---:|---:|---|
| github_downloads | 10,034 | 174.70 GB | 其中 742 个是 404 占位包，计入 `tarballs_failed`，与旧版相同 |
| repos_tar_20261117 | 11,905 | 60.89 GB | 11-17 全量转换在 NFS 只读前完成的部分。11-24 用 `gzip -t` 逐个检查，全部通过 |
| repos_tar_20261124 | 37,120 | 182.99 GB | 11-24 补转，0 失败（含 14 个末尾带点的仓库），输出在 `/mnt/data3/runke.zhong/dataflow_runs/repos_tar_20261124` |
| **合计** | **59,059** | **418.58 GB** | repos 部分 = MANIFEST 中除 github_downloads 已有仓库外的 49,025 个 |

## 4. 漏斗（文件数）

| 阶段 | 输入 | 保留 | 丢弃 | 主要原因 |
|---|---:|---:|---:|---|
| 解包 | 24,179,051 | 17,787,309 | 5,391,759 | symlink/非普通文件 3,647,411；含 null 字节（二进制）1,723,480；单文件 >5MB 20,867；仓库文件数超限 1 |
| 解码/语言 | 17,787,309 | 17,746,585 | 40,724 | 无法解码 |
| Notebook | 17,746,585 | 17,746,480 | 105 | 无法解析的 notebook |
| 质量 | 17,746,480 | 15,663,295 | 2,083,185 | 见下表 |
| 去重 | 15,663,295 | 10,165,270 | 5,498,025 | 精确 3,312,078；近重 2,185,947 |
| 配额/降采样 | 10,165,270 | 9,387,305 | 777,965 | 字节配额 742,859；大仓降采样 35,106 |

质量过滤的丢弃原因：

| 原因 | 文件数 |
|---|---:|
| low_alpha_ratio | 794,241 |
| max_line_length | 326,681 |
| auto_generated | 318,823 |
| avg_line_length | 224,380 |
| data_format_over_line_cap | 175,267 |
| html_low_visible_ratio | 100,421 |
| blocklisted_extension | 64,931 |
| html_low_visible_text | 47,122 |
| lfs_pointer | 23,940 |
| encoded_blob | 5,959 |
| too_many_lines | 1,420 |

字节配额（每种格式上限 2e9）：

| 格式 | 进入配额前 | 保留 | 丢弃字节 / 文件数 |
|---|---:|---:|---:|
| JSON | 7.23 GB | 2.00 GB | 5.23 GB / 515,935 |
| JavaScript | 3.98 GB | 2.00 GB | 1.98 GB / 226,924（11-11 版没有触顶） |
| HTML | 0.90 GB | 0.90 GB | 0 |
| XML | 0.29 GB | 0.29 GB | 0 |

- 大仓降采样只命中 1 个仓库（35,106 个文件），和 11-11 版是同一个。
- 有 1,018 个仓库过滤后变空，不写入输出。

### 4.1 近重复（Jaccard 0.7，exact 复核）

| 指标 | 本次 | 11-11 版 |
|---|---:|---:|
| LSH 候选对 | 690,063,441 | 154,189,873 |
| 预过滤后 | 606,454,908 | 103,817,035 |
| 实际复核 | 26,868,869 | 14,253,245 |
| 确认（删除） | 2,185,947 | 762,786 |
| 簇数 | 601,429 | 219,472 |
| 参与 shingle 的文件 | 3,162,168 | 1,148,154 |

## 5. 输出

### 5.1 按来源（扫描 `repos.jsonl`，字节按内容的 UTF-8 长度计）

| 来源 | 输入归档 | 输出仓库 | 输出文件 | 输出字节 | unknown |
|---|---:|---:|---:|---:|---:|
| github_downloads | 10,034 | 8,841 | 3,247,057 | 30.22 GB | 1.69% |
| repos_tar_20261117 | 11,905 | 11,794 | 1,405,356 | 11.51 GB | 1.82% |
| repos_tar_20261124 | 37,120 | 36,663 | 4,734,892 | 39.29 GB | 2.45% |
| **合计** | 59,059 | 57,298 | 9,387,305 | 81.03 GB | **2.08%** |

- 扫描口径合计 81.03 GB，比报告里的 `content_bytes_out` 83.24 GB 少约 2.7%，原因是两者计数方式不同。和旧版比较时用报告口径。
- github_downloads 只剩 8,841 个仓库（11-11 版是 9,140 个）。原因是跨批去重：repos 批每个仓库都有 stars，github_downloads 只有约 45% 有，所以内容相同的文件更多地选了 repos 批的仓库当代表，一部分 github_downloads 仓库因此被让空。

### 5.2 语言（按字节，前 20）

Markdown 18.43%、Python 14.70%、TypeScript 13.26%、Rust 8.58%、TSX 4.25%、Go 3.97%、C 3.70%、C++ 3.42%、Text 2.97%、JavaScript 2.47%、JSON 2.47%、**unknown 2.08%**、C# 1.74%、Java 1.49%、Swift 1.35%、Kotlin 1.19%、HTML 1.11%、Shell 0.97%、YAML 0.94%、Gettext Catalog 0.79%。

另外 Smali 占 0.47 GB（0.58%），Jupyter Notebook 共 10,910 个文件。

### 5.3 与 full-rules-20261111 对比

| 指标 | full-rules-20261111 | full-combined-20261124b |
|---|---:|---:|
| 输入归档 | 10,034 | 59,059 |
| 输出仓库 | 9,140 | 57,298 |
| 输出文件 | 3,631,372 | 9,387,305 |
| 内容字节（报告口径） | 34.64 GB | 83.24 GB |
| unknown 字节占比 | 1.61% | 2.08% |
| 精确去重 / 近重 | 896,812 / 762,786 | 3,312,078 / 2,185,947 |
| 配额丢弃文件 | 154,177（仅 JSON） | 742,859（JSON + JS） |
| 元数据匹配仓库（有 stars） | 4,527 | 53,552 |
| 耗时 | 4 小时 15 分 | 7 小时 35 分 |

### 5.4 U+FFFD 修复命中情况

- 替换次数没有单独计数。
- 输出里含 U+FFFD 的 notebook 共 3 个文件、4 个字符，这是上限：包括 biomind 的那 1 处，其余也可能是原文本来就有的 U+FFFD。
- 全部输出中含 U+FFFD 的文件有 4,487 个，大多是原文自带的，和这次修复无关。

### 5.5 抽查

随机抽了 6 个仓库、12 个文件，内容都正常：Go、Python、JSX、Solidity、CSS、YAML、Swift、Markdown、中文注释和中文 README 都在，没看到乱码、二进制或截断。字段齐全：`repo_path`、`commit_id`、`github_metadata`、`last_activity_year`、`files[].content/language/sha1/...`。

## 6. 存储（2026-11-25 09:30）

| 路径 | 大小 |
|---|---:|
| 输出目录合计 | 395 GB（删除 intermediate 后约 82 GiB） |
| `repos.jsonl`（最终产物） | 87.1 GB（87,106,942,669 B） |
| `intermediate/` | 314 GB（shards 148 GB；repos.ndjson 157.0 GB；signatures.ndjson 20.5 GB；index.ndjson 0.97 GB）。**已于 2026-11-25 14:59 删除**，见第 8 节 |

| 盘 | 剩余 | 已用 |
|---|---:|---:|
| `/mnt/data1` | 12T | 69% |
| `/mnt/data3`（共享） | 700G | 91% |
| `/`（根盘） | 44G | 95%（运行前 54G） |

## 7. 异常与说明

- **第一次运行失败：** `full-combined-20261124` 在第 600 个归档处因落单代理字符崩溃，修复后以 `…b` 重跑。
- **输出位置：** `/mnt/data4`（NFS）自 11-17 起服务端只读，新产物全部写在本地盘。`/mnt/data1` 根目录不可写，所以用了自己名下的 `/mnt/data1/checkpoints/`。
- **unknown 偏高：** repos 新批 unknown 为 2.45%，高于旧批，和 11-17 试跑看到的情况一致。
- **JavaScript 配额触顶：** 数据量翻倍后，JS 也触到了 2e9 上限，JSON 丢了 72%。配额要不要按数据量放大，有待决定。
- **元数据：** 仍然只有 stars，没有 forks、license、创建时间。代码也没有读取 `representative_order`，排序顺序是写死的。
- **根盘：** 运行期间根盘余量从 54G 降到 44G。原因未查，可能是容器内的临时文件，也可能是别人的占用。

## 8. 清理记录与剩余项

### 8.1 已删除（2026-11-25 14:59，用户确认）

删除前逐个确认过：realpath 就是路径本身，不是软链；没有任何 dataflow 容器在使用；`lsof` 显示没有进程占用。

| 路径 | 大小 | 说明 |
|---|---:|---|
| `/mnt/data1/checkpoints/dataflow_runs/full-combined-20261124` | 463,006,821 B（约 443 MB） | 第一次失败运行的半成品 |
| `/mnt/data1/checkpoints/dataflow_runs/smoke-20261124b` | 64,612,811 B（约 62 MB） | 回归冒烟。内含 22 个指向原始 tar 的软链，删除时只删了软链本身，目标文件仍在 |
| `/mnt/data1/checkpoints/dataflow_runs/full-combined-20261124b/intermediate/` | 336,415,010,973 B（约 313 GiB） | shards / repos.ndjson / signatures.ndjson / index.ndjson。删除后本次运行无法 `--resume`，也无法从中间文件复算 |
| 108 上的 `/tmp/outstats_20261125.*`、`/tmp/sample_20261125.py` | 很小 | 统计用的临时文件 |

删除后检查：
- `full-combined-20261124b/` 剩下 `repos.jsonl`（87,106,942,669 B，大小不变，末尾换行完整，首行能正常解析）、`report.json`（repos_out 57,298、files_out 9,387,305、content_bytes_out 83,244,493,681）、`manifest.json`、`inputs.json` 和 `.lock`。目录现在约 82 GiB。
- `/mnt/data1` 剩余空间从 11,776 GiB 增加到约 12,090 GiB。

### 8.2 保留（不动）

| 项 | 大小 | 说明 |
|---|---:|---|
| `/mnt/data3/runke.zhong/dataflow_runs/repos_tar_20261124` | 171 GB | 输入的一部分，合并输入的软链指向这里；删掉后无法复跑 |
| `/mnt/data3/runke.zhong/dataflow_runs/input-combined-20261124` | 很小 | 59,059 个软链 |
| 两个无标签旧镜像（a2292e1ca18c、dd09940eaa21） | — | 已经不存在，不需要清理 |
