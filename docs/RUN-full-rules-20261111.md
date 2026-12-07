# full-rules-20261111 清洗运行记录（启动命令与复现）

> 标注说明：**[已验证]** = 直接从 108 上的脚本/配置/日志/镜像元数据读到；**[推断]** = 根据证据推测，未找到原始记录。
> 本文件只读取 108，未启动任何清洗。

## 1. 概要

| 项 | 值 |
|---|---|
| 主机 | 108（prod-gpu-03），512 逻辑核 / 503 GB 内存 [已验证] |
| 输入 | `/mnt/data4/cleaning_data/github_downloads`（10,034 个 `<repo>_HEAD.tar.gz`）[已验证] |
| 输出 | `/mnt/data4/cleaning_data/dataflow_runs/full-rules-20261111` [已验证] |
| 镜像 | `dataflow:rules-20261111`（id `0663577ead75`，创建于 2026-11-11 13:44 +08）[已验证] |
| 规则提交 | `747bad0`（108 上代码目录不是 git 仓库，提交号来自 Mac 仓库与此前的交接记录）[推断] |
| 启动脚本 | `/home/runke.zhong/dataflow_prep_20261111/LAUNCH-rules.sh`（修改于 11-11 13:55）[已验证] |
| 配置 | `/home/runke.zhong/dataflow/configs/full-rules-20261111.yaml`，容器内 `/cfg/full-rules-20261111.yaml` [已验证] |
| 开始 / 结束 | 2026-11-12 09:05:46 → 13:20:59（日志创建/最后修改时间，Asia/Shanghai）[已验证] |
| 耗时 | `report.json` 的 `elapsed_sec` = 15296.8 s ≈ 4 h 15 min [已验证] |
| 并发 | `workers: 16`（report.json 同值）[已验证]；容器没有设置 `--cpus` / `--memory` 限制 [已验证] |
| 结果 | state=complete；10,034 个 tar 全部见到，742 个失败（404 占位，非 gzip），1 个仓库因文件数超限整仓丢弃；输出 9,140 仓 / 3,631,372 文件 / 34.64 GB [已验证] |

## 2. 完整启动命令

### 2.1 实际使用的脚本（原文）

`/home/runke.zhong/dataflow_prep_20261111/LAUNCH-rules.sh`：

```bash
#!/bin/bash
# PREPARE ONLY — do not run until the user explicitly approves.
set -euo pipefail
OUTDIR=/mnt/data4/cleaning_data/dataflow_runs/full-rules-20261111
if [ -e "$OUTDIR" ]; then echo "REFUSING: $OUTDIR already exists" >&2; exit 1; fi
cd /home/runke.zhong
nohup docker run --rm \
  --name dataflow-full-rules-20261111 \
  --user "$(id -u):$(id -g)" \
  -v /mnt/data4/cleaning_data:/mnt/data4/cleaning_data \
  -v /home/runke.zhong/dataflow/configs:/cfg:ro \
  dataflow:rules-20261111 \
  run /cfg/full-rules-20261111.yaml \
  > /home/runke.zhong/full-rules-20261111.log 2>&1 < /dev/null &
echo "started pid=$!  log=/home/runke.zhong/full-rules-20261111.log"
# afterwards: chmod -R a+rX $OUTDIR
```

要点：
- 镜像 ENTRYPOINT 是 `dataflow`，所以实际 CLI 为 `dataflow run /cfg/full-rules-20261111.yaml` [已验证，Dockerfile + docker inspect]。
- **没有传 `DATAFLOW_ENRY_SERVER` 环境变量** [已验证：脚本无 `-e`]。代码 `languages.py` 在未设置时默认使用 `<go_enry_bin>-server`，即镜像内 `/usr/local/bin/enry-server`，所以 enry 常驻服务是默认启用的 [已验证代码，运行时确实走了 server 属 推断]。
- 容器是 `--rm`，已不存在，无法 `docker inspect` 容器 [已验证：`docker ps -a` 无此容器]。
- 脚本由用户确认后才执行；具体是直接执行 `bash LAUNCH-rules.sh` 还是别的方式，shell history 里没找到记录 [缺口]，但日志起始时间与脚本一致。

### 2.2 等价的最简形式（推断）

```bash
docker run --rm --user "$(id -u):$(id -g)" \
  -v /mnt/data4/cleaning_data:/mnt/data4/cleaning_data \
  -v /home/runke.zhong/dataflow/configs:/cfg:ro \
  dataflow:rules-20261111 run /cfg/full-rules-20261111.yaml
```

## 3. 配置文件（关键参数，来自 `configs/full-rules-20261111.yaml`）

```yaml
run:
  input_dir: /mnt/data4/cleaning_data/github_downloads
  output_dir: /mnt/data4/cleaning_data/dataflow_runs
  name: full-rules-20261111
  workers: 16
  max_tarballs: 0
  steps: {unpack: true, languages: true, licenses: false, quality: true,
          notebooks: true, pii: false, dedup: true, budget: true, group: true}

unpack:
  max_file_bytes: 5242880       # 单文件 >5MB 丢
  max_repo_files: 1000000       # 仓库文件数 >1,000,000 整仓丢
  drop_binary: true
  drop_symlinks: true

languages:
  utf8_fallback: cchardet
  min_tokens_for_minhash: 5
  go_enry_bin: /usr/local/bin/enry

licenses:                        # 步骤已关闭 (licenses: false)
  drop_non_permissive: true
  keep_no_license: true

quality:
  min_alpha_ratio: 0.25          # Unicode 字母占比
  max_avg_line_len: 100
  max_line_len: 1000
  line_len_exempt: [Text, JSON, XML, HTML, Markdown, Roff, TeX]
  max_lines: 100000
  data_format_line_cap: 512
  data_format_languages: [JSON, YAML, TOML, CSV, XML, INI, Properties]
  drop_base64_hex_blobs: true
  drop_lfs_pointers: true
  auto_generated_marker_lines: 5
  html_min_visible_chars: 100
  html_min_visible_ratio: 0.20
  byte_budget: {XML: 2000000000, HTML: 2000000000, JSON: 2000000000, JavaScript: 2000000000}
  max_repo_bytes_before_downsample: 1610612736   # 1.5 GiB
  downsample_keep_ratio: 0.5
  sampling_seed: 20261111

notebooks: {strip_outputs: true, strip_images: true, stripvolatile_metadata: true}

dedup:
  minhash_permutations: 256
  ngram_size: 5
  lsh_jaccard_threshold: 0.7
  verify_jaccard: true
  verify_method: exact
  verify_prefilter_margin: 0.1
  cross_language: true
  representative_order: [stars, forks, permissive_license, earliest_repo_created]  # 注：代码未读取此项，顺序为硬编码
  repo_metadata_path: /mnt/data4/cleaning_data/dataflow_runs/repo-metadata-20261111/repo_metadata.tsv

group: {format: jsonl}
```

完整文件：`/home/runke.zhong/dataflow/configs/full-rules-20261111.yaml`（Mac 仓库 `configs/` 下同名）。
配置里的许可证、PII 均关闭。`report.json` 中 `representative_policy` = `stars_desc>forks_desc>permissive_license>earliest_created_at>first_in_sorted_input_path_then_sha1` [已验证]。

## 4. 镜像构建

- Dockerfile：`/home/runke.zhong/dataflow/Dockerfile`；两阶段：golang:1.23-alpine 编译 go-enry v2.9.6 与 `tools/enry-server`，再 python:3.12-slim 里 `pip install ".[dedup,parquet]"`，`ENTRYPOINT ["dataflow"]` [已验证]。
- 构建日志：`/home/runke.zhong/build-rules-20261111.log`（11-11 13:44 完成，输出 `naming to docker.io/library/dataflow:rules-20261111`）[已验证]。
- 构建命令本身没有找到记录（日志是 buildx 输出，不含命令行）。很可能是 [推断]：

```bash
cd /home/runke.zhong/dataflow
docker build -t dataflow:rules-20261111 . > /home/runke.zhong/build-rules-20261111.log 2>&1
```

## 5. 如何复现（写入新目录）

> ⚠️ **绝不能覆盖** `full-20261026`、`full-enry-20261105`、`full-rules-20261111`。LAUNCH 脚本在输出目录已存在时会拒绝运行，请保留这个保护。
> ⚠️ 未经用户明确确认，不要启动全量清洗。`/mnt/data4` 近期曾出现 NFS 只读和 I/O 错误，需先确认可写。

1. 复制配置并改名与输出名，例如 `full-rules-YYYYMMDD`：
   ```bash
   cd /home/runke.zhong/dataflow/configs
   sed 's/full-rules-20261111/full-rules-NEW/g' full-rules-20261111.yaml > full-rules-NEW.yaml
   # 检查 run.name、repo_metadata_path；如要与原版逐位一致保留 sampling_seed: 20261111
   ```
2. 复制 `LAUNCH-rules.sh`，把 `OUTDIR`、`--name`、配置名、日志名全部换成新名字。
3. 确认用的是同一镜像 `dataflow:rules-20261111`，且输出目录不存在，再由用户批准后启动。
4. 输入依赖：`repo-metadata-20261111/repo_metadata.tsv`（由 `scripts/build_repo_metadata.py` 生成，stars 只覆盖约 45% 的仓）。

## 6. 日志与产出

- 运行日志：`/home/runke.zhong/full-rules-20261111.log`（764 行，主要是 `committed N/10034 new archives` 与 `dedup index N` 进度，最后是 JSON 汇总）[已验证]。
- 产出目录：`manifest.json`（state=complete，fingerprint `e61e85a273cf6b19`，processed 9,292 项，failed 742 项）、`report.json`、`repos.jsonl`、`inputs.json`、`intermediate/` [已验证]。
- 预算阶段：seen 3,820,659 → kept 3,631,372；丢弃 byte_budget 154,177、repo_downsample 35,110 [已验证]。
- 相关分析文档：`docs/FUNNEL-full-rules-20261111.md`、`docs/CLEANING-RULES-VS-STACKV3-20261111.md`、`docs/RUNS-INVENTORY-20261123.md`。

## 7. 监控与验收命令（只读）

```bash
# 进度
tail -f /home/runke.zhong/full-rules-20261111.log
docker ps --filter name=dataflow-full-rules
# 完成后
R=/mnt/data4/cleaning_data/dataflow_runs/<run>
python3 -c "import json;m=json.load(open('$R/manifest.json'));print(m['state'],len(m['processed']),len(m['failed']))"
python3 -c "import json;r=json.load(open('$R/report.json'));print(r['elapsed_sec'],r['files_out'],r['repos_out'],r['content_bytes_out'])"
wc -l $R/repos.jsonl
# 运行结束后按脚本注释放开读权限
chmod -R a+rX $R
```

## 8. 缺口

- 找不到 shell history 里实际执行 LAUNCH 的那一行，也没有构建命令原文（均为推断）。
- 提交号 `747bad0` 无法在 108 上核对（目录非 git 仓库）。
- 容器已 `--rm` 删除，无法核对运行时环境变量与资源限制，只能依据脚本。
