# em_watchlist.py · 东方财富自选股同步

把每日选股结果（默认只取 **能量评级「强」**）同步到东方财富账号的自选股。
`stock_screener.py` 每日选股完成后自动调用（默认开启），也可单独作为 CLI 使用。

## 一、授权与配置（`.em.env`，不入库）

- 走东方财富「**妙想 Skills**」自选管理接口（`POST https://mkapi2.dfcfs.com/finskillshub/api/claw/self-select/*`），
  用 API Key 鉴权（请求头 `apikey`），无需账号密码或浏览器 Cookie。
- 获取 Key：东方财富 App 搜索 `skill` → 进入「妙想 Skills」平台 → 找到「自选管理 / mx-self-select」→ 领取 API Key。
- 配置：复制 `.em.env.example` 为 `.em.env`（脚本目录，已 gitignore）并填写：

```
EM_MX_APIKEY=<你的 Key>
```

  也可用环境变量 `EM_MX_APIKEY` / `MX_APIKEY`（优先级：环境变量 > `.em.env`）。`--em-env` 可指定其他配置文件。
- `EM_WATCHLIST_GROUP`：官方 API 未公开分组接口，设置后仅打印提示并忽略 —— 同步走 **默认「自选股」组 + 本地台账**（见下节）。
- 未配置 Key 时：`stock_screener.py` 打印「未配置…跳过自选同步」，不影响选股与发信。

## 二、接口

| 用途 | 接口 | 说明 |
|---|---|---|
| 查询自选 | `POST .../self-select/get` | body `{}`；响应 `data.allResults.result.dataList[]` 每行含 `SECURITY_CODE` / `SECURITY_SHORT_NAME`，解析为 `{6位代码: 名称}`（另有 `partialResults` markdown 表格兜底解析） |
| 增删自选 | `POST .../self-select/manage` | body `{"query": "自然语言指令"}`；成功返回 `status=0, code=0` 且 `data` 为结果文本（如「好的，已为您将N个标的（…）添加自选」），失败 `status=-1, code=-1, message=Failure` |

- 添加：`把000026、000525添加到我的自选股列表`（批量，`--batch-size` 默认 8 只/批；批量失败时自动逐只补发）。
- 删除：`把000026从我的自选股列表删除`（逐只）。
- 调用间隔 0.8s，网络错误重试 2 次；每日调用次数有限（超限返回 `code=113`），一次同步通常只需 查询 2 次 + 删除 N 只 + 添加 ⌈N/8⌉ 批。

## 三、默认自选组 + 本地台账（每日替换）

官方 API 只能操作默认自选股，没有分组能力，所以用**本地台账**实现「只保留当日名单」：

- 台账文件：`<store_dir>/em_watchlist_state.json`（默认 `scripts/intraday_lake/em_watchlist_state.json`），
  字段 `symbols`（6 位代码，**只记录脚本自己加进自选的**）、`names`、`date`、`updated_at`。
- 每次同步：
  1. 查询当前自选股 `existing`；
  2. `to_remove = 台账 - 今日目标`：只删除**台账内**且不在今日目标里的股票（先删旧）；
  3. `to_add = 今日目标 - 当前自选`：只添加今日目标里**当前自选没有**的股票（已在自选里的跳过，且**不记入台账**）；
  4. 添加后回查一次自选，确认真正新增的才记入台账；更新台账（`symbols` / `names` / `date` / `updated_at`）。
- 因此：**你手动添加的自选股永远不会被本脚本删除**；之前已在自选里的股票即使退出选股名单也会保留。
- `--dry-run` 只打印计划（待删除/待添加/跳过已有），不动账号、不改台账。
- 幂等：同一名单重复同步 → 删除 0、添加 0、全部跳过。
- 名单为「当日 `trade_date` 的 `energy_grade == 强`」：如 2026-12-25 选股 43 只中「强」31 只（其中 8 只已在自选 → 跳过，新增 23 只）。

## 四、接入 `stock_screener.py`

每日定时任务（`StockScreenerDaily830`）在选股、发信前自动同步（默认开启，失败只告警不影响选股与邮件）：

- 仅当：未传 `--asof`（显式回溯不改自选）、非 `--no-email` / `--email-preview`、启用了 `--with-energy`；
- 取 `email_res`（能量排序后的最终结果）里 `energy_grade == --em-grade`（默认 `强`）的股票 → `sync_from_frame()`；
- 关闭：`--no-em-sync`；Key 路径：`--em-env`；评级：`--em-grade`。

| 参数 | 默认 | 说明 |
|---|---|---|
| `--no-em-sync` | off | 关闭东方财富自选同步 |
| `--em-env` | 脚本目录 `.em.env` | 自选配置（`EM_MX_APIKEY=...`） |
| `--em-grade` | `强` | 同步到自选的能量评级 |

## 五、命令行用法

```bash
# 查看当前自选股 + 本地台账（只读）
py em_watchlist.py list

# 预览同步计划（不动账号）
py em_watchlist.py sync --date 2026-12-25 --grade 强 --dry-run

# 实际同步（--date 默认取 screener_results 最新 trade_date）
py em_watchlist.py sync --date 2026-12-25 --grade 强

# 手动加/删单只（add 不记台账，不会被每日同步删除；remove 若在台账中同时移出台账）
py em_watchlist.py add 002139 603809
py em_watchlist.py remove 002139
```

| 子命令/参数 | 说明 |
|---|---|
| `list` | 查询自选股并显示本地台账 |
| `sync --date YYYY-MM-DD` | 默认 `screener_results` 最新 `trade_date`；读取优先数据湖视图，为空/不可用回退 `<store_dir>/screener_results/*.parquet` |
| `sync --grade 强` | 能量评级筛选（默认 `强`） |
| `sync --dry-run` / `--limit N` / `--batch-size 8` | 只看计划 / 最多添加 N 只（测试）/ 每批添加数量 |
| `--db` / `--store-dir` / `--em-env` | 数据湖路径 / parquet 存储目录（台账也放这里）/ 自选配置文件 |

## 六、限制与排障

- 仅操作默认「自选股」组（妙想 API 无公开分组接口）；如需专用分组，备选方案是逆向 `myfavor.eastmoney.com/v4/webouter/*`（需浏览器 Cookie，会过期），本脚本未采用。
- Key 失效（`401`）或每日调用次数达上限（`code=113`）：同步失败只打印告警，不影响选股、邮件；次日重试，台账保持上次成功状态。
- `manage` 对「已在自选里重复添加 / 不在自选里删除」也可能返回成功文案，所以判断以**查询结果**为准（同步开始前查询一次，添加后回查一次）。
- 首次使用 `list` 确认解析正常；若你的账号自选为空，`existing` 为空，全部目标都会作为新增加入并记入台账。
