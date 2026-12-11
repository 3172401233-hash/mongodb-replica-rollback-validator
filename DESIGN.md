# 副本集网络分区回滚验证器 — 设计说明

本项目用确定性的离散事件模拟器重现 MongoDB 副本集在网络分区下的双主分叉、
回滚、重试与写关注交互，并用一组规则校验器逐条核对任务中的硬性要求。
所有时间均为虚拟时钟，结果可复现；不依赖任何第三方库。

## 1. 场景时间线

1. **基线阶段**：三节点副本集 `n0/n1/n2`，`n0` 为 primary，稳态写入建立基线
   吞吐与 P99；同机另一个分片 `shardB` 独立运行，作为未受影响分片对照。
2. **分区阶段**：`n0` 被隔离。多数派侧（`n1/n2`）在 term 2 选出新主 `n1`，
   并产生新的 epoch（连接令牌）。旧主 `n0` 因看不到更高 term，继续以 term 1
   接受本地 `w:1` 写入，形成分叉分支。
3. **旧连接写关注**：持有 epoch 1 的旧连接继续向旧主发送基于旧提交点的
   `w:majority` 请求；该请求永远拿不到第二个 ack，超时后被显式失败；旧主被
   围栏时仍存活的等待者也会被强制失败并登记冲突。
4. **恢复阶段（heal）**：分区解除后按四个定时阶段执行回滚：
   - `analyze`：围栏旧主（冻结 term、拒绝新写入、失败全部等待者），基于
     term/optime + 哈希链找到共同入口，分类分叉条目；
   - `truncate`：截断旧主 oplog 分叉尾部，回滚可解释条目、隔离不可解释条目，
     并在新主的会话表安装 ROLLED_BACK 墓碑（重试围栏）；
   - `catchup`：旧主追平新主 oplog，文档主状态与新主收敛；
   - `report`：发布包含共同入口、可解释/不可解释计数与重试键集合的回滚报告。
5. **重试阶段**：客户端用原 session/txn 号向新主重试回滚前事务，墓碑直接
   返回 `RetryConflict` 并登记 `RETRY_BLOCKED`，杜绝二次提交。

## 2. 关键机制与需求映射

| 需求 | 实现位置 | 校验规则 |
| --- | --- | --- |
| 切换后仅一个可写主库 | `ReplicaSet.elect` 仅作用于可达成员；heal 时 `Member.fence` | R1 |
| 分叉完整收敛 | `truncate_branch` + `catch_up`，文档快照逐节点比对 | R2 |
| 明确报告回滚范围 | `RollbackReport`（共同入口、记录数、两类计数、围栏键） | R3 |
| 已确认数据不静默消失 | 客户端 outcome 终态机 + 冲突账本，回滚/冲突均带原因 | R4 |
| 旧主旧连接不能推进 oplog | term 围栏 + epoch 校验 + R5 残留旧 term 条目扫描 | R5 |
| 重试不能二次提交 | 新主会话表 ROLLED_BACK 墓碑，`accept_write` 前置拦截 | R6 |
| 无法解释的写入显式冲突 | 独立有界 preimage 窗口，槽位复用即 `UNEXPLAINABLE_WRITE` | R7 |
| 旧写关注请求显式失败 | 写关注队列超时 + 围栏 `fail_all`，登记 `STALE_WRITE_CONCERN` | R8 |
| 恢复 ≤ 10 秒 | 回滚四阶段虚拟计时，`recovery_window()` 汇总 | R9 |
| 吞吐 ≥ 基线 75% | 基线/恢复后两阶段 `PhaseMetrics` 比值 | R10 |
| P99 增幅 ≤ 20% | `LatencyRecorder` 百分位比值 | R11 |
| 内存全部有真实上限 | oplog/preimage/会话表/等待队列/回滚日志/冲突账本均有硬上限 | R12 |
| 未受影响分片正常服务 | `shardB` 独立时钟负载，零拒绝且 term 不变 | R13 |

## 3. oplog 截断与记录复用

- oplog 是固定容量的环形结构（`CappedOplog`），满后驱逐最旧条目。
- preimage 保存在**独立且更小**的有界窗口中，模拟真实的 preimage 集合：
  条目仍在 oplog 中时，其 preimage 可能已被复用。此时回滚无法重建旧值，
  该条目被标记为不可解释，进入冲突账本，文档主状态按权威分支对齐，
  分叉值进入 `DocumentStore._conflict_values` 隔离区而非静默删除。
- 哈希链（`prev_hash/entry_hash`）保证共同入口匹配不会把同 optime 不同内容
  的条目误判为共同历史；找不到任何共同入口时抛出 `NoCommonPoint`，
  对应需要人工 resync 的致命状态。

## 4. 有界内存

所有资源在 `Limits` 中集中声明硬上限，`MemoryRegistry` 在每个采样点记录峰值
与越界事件：

- oplog 条目数、preimage 窗口、会话重试表、写关注等待者、回滚日志、冲突账本。
- 表满时抛 `TableFull`/`RollbackOverflow`，由上层转化为背压或致命冲突，
  绝不静默覆盖活跃记录。

## 5. 故障注入

`FaultInjection` 提供四类负向开关，用于证明校验器真的能抓到违规：

- `dual_primary_after_heal`：heal 后保留两个可写主 → R1/R5 失败；
- `allow_old_primary_appends`：绕过围栏在旧 term 追加 → R1/R2/R5 失败；
- `skip_fence_tombstones`：不装重试墓碑 → R6 失败（重试被再次接受）；
- `slow_recovery_seconds`：拉长 catch-up → R9 失败。

## 6. 运行方式

```bash
python3 -m rollback_validator.cli            # 主场景，13 条规则全通过
python3 -m rollback_validator.cli --json out.json
python3 -m rollback_validator.cli --dual-primary-fault   # 负向用例
python3 -m unittest discover -s tests        # 38 个测试
```
