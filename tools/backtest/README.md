# 推送回测工具

这套脚本用于评估 TG 推送和策略因子：把服务器上的判定日志和币安 1 分钟 K 线对齐，计算每条信号之后的走势。

2026-12 那次推送精简（静音不发、下跌只发集体异动、追高过滤、每币每天 2 条）就是用这套脚本得出的结论。以后每次改策略，都用同一套脚本前后对比。

## 工作目录

脚本的第一个参数是工作目录 `<bt_dir>`，**放在仓库外面**，因为 K 线缓存有好几 GB。目录结构如下：

```
<bt_dir>/
  data/      从服务器下载的日志（见下）
  klines/    fetch_klines.py 的缓存，每页一个 JSON
```

## 数据来源

日志在服务器的 `/opt/crypto-monitor/data/runtime/market_monitor/` 下：

| 文件 | 内容 | 用到它的脚本 |
|---|---|---|
| `push_router_shadow.jsonl` | 推送路由的每一条判定，包括发出的、被拦的、拦截原因，以及特征：`move15_pct`、`vol5x`、`qv24` | outcomes / simulate_policies / replay_router / move15_router |
| `discovery_shadow.jsonl` | 异动发现的原始触发记录，含累计涨幅 `runup_pct` | outcomes |
| `actionable_policy_shadow.jsonl` | 旧策略高分候选（评分 ≥75），带 5 项确认明细 | factor_actionable / factor_components |
| `derivatives_factor_shadow.jsonl` | 旧策略全部候选及衍生品因子。**2026-12 起已停止记录**，旧文件仍可用 | factor_population / oi_contracts / move15_population |

下载时建议先在服务器上 `gzip -c` 再传回本地，直接用 SFTP 拉大文件容易卡住。

## 统一口径

- **入场价**：信号所在分钟的下一分钟开盘价，模拟看到 TG 消息后才下单。
- **收益方向**：所有收益都按信号方向计正负，上涨信号涨了为正，下跌信号跌了为正。
- **`w3`**：60 分钟内先到 +3% 记为 1，先到 −3% 记为 −1，都没到记为 0。同一根 K 线里两边都碰到，按输算。
- **`run10` / `EV105`**：4 小时内先到 +10% 还是先到 −5%。期望值的算法是：先到 +10% 记 10，先到 −5% 记 −5，都没到就取 4 小时收益，最后再扣 0.1% 手续费。
- **剔除时段**：12-05 05:30–08:30（北京时间）那次全市场急跌。
- **显著性**：t 值按天聚类计算，同一天的信号视为一组。因子看月度排名相关性（IC），只有 6 个月里方向都一致、且 |t| > 2 才算可信。

## 常用流程

```powershell
# 1. 拉 K 线：每条信号之后 245 分钟的数据，按币种合并区间后分页请求
python tools/backtest/fetch_klines.py <bt_dir>/data/push_router_shadow.jsonl 2026-11-17T05:25:00+00:00 <bt_dir>/klines

# 2. 计算每条判定的后续走势，生成 outcomes.pkl
python tools/backtest/outcomes.py <bt_dir>

# 3. 用仓库里的 PushRouter 代码和指定配置，把历史信号按时间顺序重放一遍，对比新旧方案
$env:PYTHONPATH = "apps/market_monitor/backend"
python tools/backtest/replay_router.py <bt_dir> apps/market_monitor/config/config.json apps/market_monitor/backend
```

其他脚本：

| 脚本 | 用途 |
|---|---|
| `simulate_policies.py` | 用简化逻辑比较几套推送方案（P0–P5），并看每类信号前后两半时间是否稳定 |
| `move15_router.py` | 按"信号前 15 分钟已走幅度"分组，看各类推送的表现 |
| `factor_actionable.py` / `factor_components.py` | 旧策略的评分、5 项确认、评分各组成部分，分别检验有没有用 |
| `factor_population.py` | 全部候选：评分全区间、资金费率、基差、OI 的检验 |
| `oi_contracts.py` / `move15_population.py` | 区分按合约张数算的 OI 和按 USDT 计价的 OI，并检验 15 分钟价格涨幅 |
| `uncovered.py` | 找出 K 线缓存还没覆盖到的事件，只为这些事件补拉 |

## 已知结论（2026-12）

- 旧策略的评分和后续走势**负相关**：评分越高，后面越差。5 项确认、资金流、盘口、基差、资金费率都没有作用。
- `oi_change_pct` 按 USDT 计价（合约张数 × 价格），会随价格一起涨跌。上涨信号里看到的"OI 效应"其实是价格本身的涨幅。按合约张数算，OI 只对下跌信号有一点作用。
- 真正稳定的因子是**信号方向上 15 分钟内已走的幅度**：上涨超过 12% 后，后续明显回吐。推送路由里的 `chase_filter` 就是据此设置的。
