# 应急开关控制器本地实验 · 策略对比报告

批次目录：`/workspace/results/lab-20261206-045137`

## 1. 结论摘要

- **失败请求（到达实例后返回 503 的应用失败）**：统一清除 **22** 条，探测逐实例解除 **0** 条，逐实例策略减少 **22** 条。
- **基础设施不可达请求**（inst-4 被真实 kill 的离线窗口）：两种策略均为 **41 / 41** 条——故障注入完全相同，差异只来自恢复策略。
- **降级覆盖时长**（4 个实例实际应用 degraded 配置的秒数之和）：统一清除 **31.49 实例·秒**，逐实例解除 **50.43 实例·秒**（多保持降级 **18.94 实例·秒**）。
- **降级兜底请求数**：统一清除 94 条，逐实例 151 条——多出来的降级时长换来的是过载窗口内零 503。
- **Fencing 校验**：staged 运行 5/5 项全部通过；旧到期动作与迟到的旧清除报文均未能关掉刚续好的开关。

两种策略面对完全相同的脚本化故障时间线（同一批真实进程、同一负载曲线、同一杀实例/重启时刻、同一旧动作重投），因此指标差异可归因于恢复决策。

## 2. 实验拓扑与时间线

控制器 1 个（HTTP），实例 4 个（独立 OS 进程，各自 HTTP 端口），流量生成器以 12 req/s 轮询打向 4 个实例，持续 27s。实例在 normal 模式下模拟高成本特性：延迟随负载上升，`p_fail=clamp((load-0.7)/0.3)*0.55`；degraded 模式直接返回廉价兜底（200，`degraded:true`，无失败）。

| 时刻 | 事件 | 观测 |
| --- | --- | --- |
| t=0 | 控制器启用应急开关 epoch=1（全量 degraded，TTL=10.0s） | 4 实例均同步 ack |
| t=1.5s | SIGKILL 杀掉 inst-4（真实离线） | 连接拒绝计入 unreachable |
| t=6.0s / 8.0s | inst-1 / inst-3 负载回落到安全区(≤0.70) | 到期探测时为 safe |
| t=T0=10.0s | epoch=1 到期：uniform 盲清全部可达实例；staged 探测后只释放 safe 实例 | 见各策略事件流 |
| t=12.5s | 重投旧到期动作 epoch=1 | 控制器 epoch 栅栏拒绝 |
| t=13.5s | 向 inst-2 直投迟到的 epoch=2 NORMAL 清除 | 实例高水位拒绝(409)/幂等 |
| t=15.0s | inst-4 进程重启并重新注册 | 控制器按实例推送最新 desired |
| t=18.0s / 19.0s | inst-2 / inst-4 负载回落安全区 | staged 第二次探测通过 |
| t=T1=22.0s | staged 续期租约 epoch=3 到期，再次探测后释放剩余实例 | 全部回到 normal |

## 3. 总体指标对照

| 指标 | 统一清除 uniform | 探测逐实例 staged | 差异(staged-uniform) |
| --- | --- | --- | --- |
| 总请求数 | 324 | 324 | +0 |
| 成功(200) | 261 | 283 | +22 |
| 应用失败 503 | 22 | 0 | -22 |
| 不可达(连接失败/超时) | 41 | 41 | +0 |
| 其他 HTTP 错误 | 0 | 0 | +0 |
| 失败请求合计 | 63 | 41 | -22 |
| 降级兜底请求数 | 94 | 151 | +57 |
| 正常高成本成功 | 167 | 132 | -35 |
| 实际降级时长(实例·秒) | 31.49 | 50.43 | +18.94 |

## 4. 分实例对照

### inst-1

| 策略 | 路由请求 | 503 | 不可达 | 降级兜底 | 可达端失败率% | 降级秒数 | 实际降级区间(t 秒) | 过载窗口内 503 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 统一清除 | 81 | 0 | 0 | 30 | 0.0 | 9.99 | [0.0→10.0] epoch1 applied_normal | 0（窗口 None） |
| 探测逐实例解除 | 81 | 0 | 0 | 30 | 0.0 | 9.99 | [0.0→10.0] epoch1 applied_normal | 0（窗口 None） |

### inst-2

| 策略 | 路由请求 | 503 | 不可达 | 降级兜底 | 可达端失败率% | 降级秒数 | 实际降级区间(t 秒) | 过载窗口内 503 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 统一清除 | 81 | 15 | 0 | 30 | 18.5 | 10.0 | [0.0→10.0] epoch1 applied_normal | 15（窗口 [10.0, 18.0]） |
| 探测逐实例解除 | 81 | 0 | 0 | 66 | 0.0 | 22.0 | [0.0→22.0] epoch1 applied_normal | 0（窗口 [10.0, 18.0]） |

### inst-3

| 策略 | 路由请求 | 503 | 不可达 | 降级兜底 | 可达端失败率% | 降级秒数 | 实际降级区间(t 秒) | 过载窗口内 503 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 统一清除 | 81 | 0 | 0 | 30 | 0.0 | 10.0 | [0.0→10.0] epoch1 applied_normal | 0（窗口 None） |
| 探测逐实例解除 | 81 | 0 | 0 | 30 | 0.0 | 10.0 | [0.0→10.0] epoch1 applied_normal | 0（窗口 None） |

### inst-4

| 策略 | 路由请求 | 503 | 不可达 | 降级兜底 | 可达端失败率% | 降级秒数 | 实际降级区间(t 秒) | 过载窗口内 503 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 统一清除 | 81 | 7 | 41 | 4 | 17.5 | 1.5 | [0.0→1.5] epoch1 process_killed | 7（窗口 [15.0, 19.0]） |
| 探测逐实例解除 | 81 | 0 | 41 | 25 | 0.0 | 8.44 | [0.0→1.5] epoch1 process_killed; [15.1→22.0] epoch3 applied_normal | 0（窗口 [15.0, 19.0]） |

## 5. Fencing 与迟到回执验证（staged 运行）

| 校验项 | 结果 | 证据 |
| --- | --- | --- |
| 旧到期动作(epoch=1)重投被控制器 CAS/epoch 栅栏拒绝 | ✅ 通过 | redelivery.status=200, fenced=True, reason=stale_epoch action=1 current=3 (current_epoch=3); controller fenced events=1 |
| 迟到的 epoch=2 清除直投已续期的 inst-2 被实例高水位拒绝(409) | ✅ 通过 | stray POST /config epoch=2 -> HTTP 409, body={"ok": false, "error": "stale_epoch", "received_epoch": 2, "applied_epoch": 3, "instance_id": "inst-2"} |
| 控制器对 inst-2 的配置序列单调推进，续期后无旧 epoch 清除生效 | ✅ 通过 | inst-2 ack sequence (epoch,mode)=[(1, 'degraded'), (3, 'degraded'), (4, 'normal')]; renewal_epoch=3 |
| 保护窗口内 inst-2 持续实际应用续期配置(epoch=3, degraded) | ✅ 通过 | samples=18; first=[(13.3, 3, 'degraded', True), (13.8, 3, 'degraded', True)]; last=[(21.3, 3, 'degraded', True), (21.8, 3, 'degraded', True)] |
| 离线 inst-4 迟到重启后收到并应用续期降级配置(迟到回执) | ✅ 通过 | inst-4 degraded intervals=[(0.0, 1.5, 1, 'process_killed'), (15.068, 22.003, 3, 'applied_normal')] |

关键事件序列（控制器事件流摘录）：

| 时间 | 事件 | 细节 |
| --- | --- | --- |
| 04:52:08.604 | instance_registered | inst-1 had_desired=False desired_epoch=None |
| 04:52:08.705 | instance_registered | inst-2 had_desired=False desired_epoch=None |
| 04:52:08.803 | instance_registered | inst-3 had_desired=False desired_epoch=None |
| 04:52:08.911 | instance_registered | inst-4 had_desired=False desired_epoch=None |
| 04:52:08.948 | switch_enabled | epoch=1 strategy=staged ttl=10.0s targets=['inst-1', 'inst-2', 'inst-3', 'inst-4'] |
| 04:52:18.947 | expiry_fired | epoch=1 strategy=staged renewed=False |
| 04:52:18.951 | expiry_probe | inst-1 -> safe load=0.35 |
| 04:52:18.951 | expiry_probe | inst-2 -> unsafe load=0.98 |
| 04:52:18.951 | expiry_probe | inst-3 -> safe load=0.45 |
| 04:52:18.951 | expiry_probe | inst-4 -> offline load=None |
| 04:52:18.951 | staged_release_start | {"clear_epoch": 2, "safe": ["inst-1", "inst-3"]} |
| 04:52:18.955 | subset_renewal | {"renew_epoch": 3, "unsafe": ["inst-2"], "offline": ["inst-4"]} |
| 04:52:18.956 | recovery_complete |  |
| 04:52:21.458 | expiry_redelivery_received |  |
| 04:52:21.458 | expiry_action_fenced | epoch=1 reason=stale_epoch action=1 current=3 redelivery=True |
| 04:52:24.024 | instance_registered | inst-4 had_desired=True desired_epoch=3 |
| 04:52:30.955 | expiry_fired | epoch=3 strategy=staged renewed=True |
| 04:52:30.957 | expiry_probe | inst-2 -> safe load=0.4 |
| 04:52:30.957 | expiry_probe | inst-4 -> safe load=0.5 |
| 04:52:30.958 | staged_release_start | {"clear_epoch": 4, "safe": ["inst-2", "inst-4"]} |
| 04:52:30.961 | recovery_complete |  |

## 6. 机制要点：为什么旧到期动作关不掉新开关

1. 每次期望配置变更都分配控制器内单调递增的 **epoch fencing token**；实例维护 `applied_epoch` 高水位，`epoch <= applied_epoch` 的配置一律 409 拒绝（同 epoch 同模式幂等）。
2. 到期动作绑定它所过期的租约 epoch。T0 恢复时，safe 实例拿到 clear epoch=2；受影响的 inst-2/inst-4 通过**仅面向受影响子集**的续期拿到 epoch=3 和新的截止时间，并为 epoch=3 单独调度下一次到期。
3. 旧 epoch=1 到期动作的重投到达时，`fence_expiry_event` 发现 `1 < 当前 epoch=3` 且动作已完成，直接在控制器入口 fencing，不产生任何配置下发。
4. 即使一条延迟的 epoch=2 清除报文绕过控制器直投 inst-2，实例侧高水位（已应用 epoch=3）返回 409——两道栅栏都挡住了“旧到期动作关掉刚续好的开关”。
5. inst-4 进程在 t=1.5 被真实 kill，t=15 重启后重新注册，控制器只向它推送其最新 desired（epoch=3 降级），随后周期回执持续上报实际应用配置与计数器，完成迟到回执闭环。

## 7. 复现

```bash
cd /workspace/emergency_switch_lab
python3 test_fencing.py            # 纯逻辑/状态机单测（不依赖网络）
python3 run_all.py --preset quick  # 快速端到端（约 40s）
python3 run_all.py                 # 标准时间线双策略对比（约 2 分钟）
```
产物：`results/<batch>/<strategy>/` 下有 `client_requests.jsonl`（逐条请求）、`controller/events.jsonl`（控制事件）、`controller/reports.jsonl`（实例回执）、`scenario_actions.jsonl`（脚本动作）、注入响应与 `run_meta.json`；批次根目录有 `comparison.json`、`comparison.md`、`report.html`。

> 说明：负载与上游失败为确定性脚本化模型（同一 seed 族），用于受控对照；真实环境中应把 `/health` 的 load 替换为真实指标、把探测替换为就绪/流量探针。