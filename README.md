# 本地应急开关控制器 · 故障降级 / 到期恢复对照实验

线上故障时可以暂时切掉高成本功能。本仓库用**真实本地 HTTP 服务**搭了一个可运行的应急开关控制器实验台，回答三个问题：

1. 开关到期时，实例状态并不整齐——有的实例仍离线（进程被真实 `SIGKILL`），有的负载已回到安全区；
2. 恢复策略二选一：**统一清除**（到期盲清所有实例） vs **探测通过后逐实例解除**（只释放安全实例，仅对受影响子集续期）；
3. 续期之后，**旧的到期动作 / 迟到的旧清除报文不能把刚续好的开关关掉**——用单调 `epoch` fencing 在控制器和实例两层拦截。

实验用同一套脚本化故障时间线各跑一遍两种策略，逐条记录请求结果与每实例**真正应用**的配置，对照失败请求数与降级持续时间。

> 本次标准批次结果见 [`results/lab-20261206-045137/comparison.md`](results/lab-20261206-045137/comparison.md) 与可交互图表 [`results/lab-20261206-045137/report.html`](results/lab-20261206-045137/report.html)（浏览器打开，图表带悬停提示、暗色模式、数据表）。

## 实测结论（canonical 时间线，Python 3.11 标准库）

| 指标 | 统一清除 `uniform` | 探测逐实例 `staged` |
| --- | ---: | ---: |
| 总请求数（12 req/s × 27s，4 实例轮询） | 324 | 324 |
| 到达实例后的应用失败（HTTP 503，过载） | **22**（inst-2 窗口 15 + inst-4 重启后窗口 7） | **0** |
| 实例离线导致的不可达（连接拒绝） | 41 | 41（故障注入完全相同） |
| 失败请求合计 | 63 | 41 |
| 降级兜底成功请求（200 + `degraded:true`） | 94 | 151 |
| 实际降级时长（4 实例之和，实例·秒） | 31.49 | 50.43（多保持 18.94） |
| Fencing / 迟到回执校验 | — | **5/5 通过** |
| 状态机单元测试 | — | **42/42 通过** |

结论：统一清除在 T0（t=10s）就把仍高负载的 inst-2（load 0.98，t=18s 才回落）和重启后仍高负载的 inst-4（t=15s 重启、t=19s 才回落）放回正常高成本路径，分别放出 15 和 7 个 503（可达端失败率约 18%；正常路径 p95 延迟 ~222ms，降级兜底 p95 ~14ms）。逐实例策略在 T0 探测后只释放已安全的 inst-1/inst-3（t=6/8s 已回落），对 inst-2/inst-4 以新 epoch 续期到 T1（t=22s），第二次探测确认全部安全后才解除——多付 18.94 实例·秒的降级时长，换来过载窗口内 **0 个应用失败**；离线窗口的 41 个不可达是进程故障本身造成的，两种策略无法消除，且数量完全一致，保证对照公平。

## 时间线脚本（canonical，两策略完全相同）

| t (s) | 动作 |
| --- | --- |
| 启动前 | 启动 1 个控制器 + 4 个实例进程（uniform 用端口块 8200–8204，staged 用 8300–8304） |
| 0 | `POST /enable`：开关 epoch=1，全量 `degraded`，TTL=10s；4 实例同步应用并 ack |
| 1.5 | `SIGKILL` inst-4（真实进程崩溃 → 连接拒绝；它此前已应用 epoch=1） |
| 6 / 8 | inst-1 load→0.35、inst-3 load→0.45（回到 ≤0.70 安全区） |
| 10 = T0 | 控制器调度器触发 epoch=1 到期：`uniform` 直接下发 epoch=2 NORMAL 给全部实例；`staged` 先 `/health` 探测，safe={inst-1,inst-3} 发 epoch=2 解除，affected={inst-2(unsafe 0.98), inst-4(offline)} 发 **epoch=3 仅续期**（TTL 12s，截止 T1=22），并为 epoch=3 单独调度到期 |
| 12.5 | 重投旧到期事件 `POST /redeliver-expiry {epoch:1}`（模拟 at-least-once 重复投递/陈旧定时器）→ 控制器栅栏拒绝 `stale_epoch action=1 current=3` |
| 13.5 | 绕过控制器，向 inst-2 直投迟到的 epoch=2 NORMAL 清除报文（模拟延迟的首批清除扇出）→ inst-2 高水位已到 3，返回 **409 stale_epoch** |
| 15 | inst-4 进程重启并重新 `POST /register` → 控制器只向它推送其最新 desired（epoch=3 degraded）→ 应用并持续上报回执（迟到回执闭环）；其 load=0.95 |
| 18 / 19 | inst-2 load→0.40、inst-4 load→0.50 |
| 22 = T1 | epoch=3 到期，二次探测 inst-2/inst-4 均 safe → 发 epoch=4 NORMAL 解除 |
| 27 | 停止流量；再 drain 2s 收齐回执；拉取 `/state` 与各实例 `/health` 存档；拆除进程 |

## 核心机制：两层 epoch fencing

- **控制器侧**：每次期望配置版本分配单调递增的 `epoch`；到期动作绑定它所过期的租约 epoch。`fence_expiry_event(action_epoch, current_epoch, status)` 在动作入口做 CAS 式判定——`action_epoch < current_epoch`（已被安全解除/子集续期推进）或动作已完成，一律拒绝并记 `expiry_action_fenced`，不产生任何配置下发。续期只更新受影响实例的 `desired/lease_epoch`，并为新 epoch 挂新的到期动作；旧动作的重投无法触及新租约。
- **实例侧**：每个实例维护 `applied_epoch` 高水位。`epoch < applied_epoch` → 409 `stale_epoch`；同 epoch 不同 mode → 409 `epoch_conflict`（版本不可变）；同 epoch 同 mode → 幂等返回。因此即使旧清除报文绕过控制器直达已续期的实例，也会被拒绝。
- **实际应用配置跟踪**：控制器保存每个实例的 `desired`（期望）与 `applied`（来自同步 apply ack 和每 0.5s 的 `/report` 回执），回执含 applied 快照、load、请求计数器；全部控制事件写 `controller/events.jsonl`，回执时序写 `controller/reports.jsonl`。分析器据此重建每个实例**真实处于 degraded 的区间**（含进程被杀/重启的化身边界），而不是只看控制器下发了什么。

## 代码地图（`emergency_switch_lab/`，仅依赖 Python 3.11 标准库）

| 文件 | 角色 |
| --- | --- |
| `labcommon.py` | JSONL 写入、HTTP 客户端、健康等待、安全负载阈值与失败概率模型 |
| `controller_server.py` | 应急开关控制器：核心状态机 `ControllerCore`、epoch 栅栏、探测恢复（uniform/staged）、子集续期、堆式到期调度器、HTTP API |
| `instance_server.py` | 实例服务（可独立运行的真实 HTTP 进程）：epoch 高水位配置防护、`/v1/expensive` 正常高成本路径（负载相关延迟+503）与降级兜底、`/admin/load` 故障注入、周期回执与注册 |
| `workload.py` | 并发流量生成器：精确节拍轮询，逐条记录客户端视角结果到 `client_requests.jsonl` |
| `scenario.py` | 场景编排：拉起/拆除真实子进程、脚本时间线、kill/重启、负载注入、旧动作重投与陈旧报文注入、证据收集 |
| `analyze.py` | 从 JSONL 证据计算指标、重建降级区间、校验 fencing，生成 `comparison.json` / `comparison.md` / `report.html`（内联 SVG 图表） |
| `run_all.py` | 一键入口：先跑 42 项状态机自测，再依次跑两种策略，最后分析出报告并更新 `results/latest` 软链 |
| `test_fencing.py` | 不依赖网络的单元/状态机测试（假传输复用真实 `InstanceState` 逻辑，覆盖完整续期+栅栏+迟到注册序列与 uniform 盲清） |

## 如何运行

要求：Python 3.11+（仅标准库），Linux/macOS；端口 8200–8204、8300–8304 未被占用。

```bash
cd /workspace/emergency_switch_lab

python3 test_fencing.py          # 42 项断言：epoch 防护、栅栏、两种恢复状态机
python3 run_all.py --preset quick   # 快速端到端（约 40–60s，时间线压缩）
python3 run_all.py                 # 标准 canonical 双策略对比（约 2 分钟，复现本 README 数字）
# 只跑一个策略 / 指定批次目录：
python3 scenario.py --strategy staged --preset quick --batch-dir /tmp/my-batch
python3 run_all.py --strategies staged --batch-dir /tmp/staged-only
```

产物：

```
results/<batch>/
├── selftest_output.txt            # 单元测试完整输出
├── comparison.json                # 全部指标、区间、fencing 校验（机器可读）
├── comparison.md                  # 中文对比报告（表格 + 事件序列）
├── report.html                    # 可视化报告（4 张 SVG 图 + 数据表 + 悬停提示）
├── latest -> lab-<timestamp>       # 最近一次批次软链（results/latest）
├── uniform/  和  staged/
│   ├── run_meta.json              # 时间线参数、时钟对齐锚点、端口、动作日志
│   ├── client_requests.jsonl      # 每条请求：t/instance/status/outcome/degraded/latency
│   ├── scenario_actions.jsonl     # 每个脚本动作的时刻与响应摘要
│   ├── enable_response.json / stale_redelivery_e1.json / stray_clear_inst2.json
│   ├── final_state.json / final_health.json
│   ├── controller/
│   │   ├── events.jsonl           # 控制器全部控制事件（启用/到期/探测/恢复/续期/栅栏…）
│   │   └── reports.jsonl         # 各实例每 0.5s 的实际应用配置 + 计数器回执
│   ├── controller.log / inst-*.log
```

### 手动交互式体验

```bash
cd /workspace/emergency_switch_lab
python3 controller_server.py --port 9000 --out-dir /tmp/ctrl \
  --instance inst-1=http://127.0.0.1:9001 &
python3 instance_server.py --id inst-1 --port 9001 \
  --controller http://127.0.0.1:9000 --load 0.95 &

curl -s localhost:9000/healthz
curl -s -X POST localhost:9000/enable -H 'Content-Type: application/json' \
  -d '{"ttl_s":30,"strategy":"staged","renew_ttl_s":20}'
curl -s localhost:9000/state | python3 -m json.tool
curl -s -X POST localhost:9001/v1/expensive | python3 -m json.tool   # 应返回 degraded 兜底
curl -s -X POST localhost:9000/redeliver-expiry -H 'Content-Type: application/json' -d '{"epoch":1}'
```

## 指标口径与对账

- **应用失败 503**：客户端收到 HTTP 503（实例 normal 模式下模拟高成本上游过载）；**不可达**：连接拒绝/超时（`status=0`，主要来自 inst-4 被 kill 的窗口）；两者分开统计，不把进程故障算成策略失败。
- **降级时长**：由 `config_ack` / `applied_reported` / 周期回执中的实际 applied 模式重建区间，并以 kill/restart 动作切分进程化身；与客户端日志中 `degraded:true` 请求的时间跨度、实例侧计数器三方对账（例如 canonical staged 的 inst-2：服务端 `degraded_served=66, failed=0, stale_rejects=1`，与客户端 66 条降级、0 个 503、1 次 409 完全一致）。
- 两策略使用同一 seed 族与同一脚本时间线；请求总数均为 324，不可达均为 41，差异可归因于恢复决策。

## 模型边界（向真实系统映射）

负载与上游失败是脚本化的确定性模型（`p_fail=clamp((load-0.7)/0.3)*0.55`），用于受控对照；真实落地时把 `/health` 的合成 `load` 换成真实饱和度/错误率指标、把探测换成就绪探针与流量探针，把 epoch 存入持久化存储并配合控制器主备/租约即可。本实验验证的是**控制面语义**：期望配置与实际应用的对账、按实例的点式恢复、子集续期、以及旧动作/旧报文的 fencing——这些与具体负载模型无关。
