# mongodb-replica-rollback-validator

确定性离散事件模拟器 + 规则校验器，用于验证 MongoDB 副本集在网络分区、双主分叉
与回滚场景下的数据安全不变量、恢复 SLO 与内存上限。

## 需求覆盖

- 分区后仅一个可写主库，旧主与旧连接被 term/epoch 围栏，不能继续推进 oplog；
- 回滚分支完整收敛，回滚范围（共同入口、可解释/不可解释计数、重试键）显式报告；
- 已向客户端确认的数据不会静默消失，回滚与冲突均保留在 outcome/冲突账本中；
- 回滚前事务的重试被新主墓碑拦截，无法二次提交；
- oplog 槽位与 preimage 复用导致的不可解释写入进入显式冲突状态；
- 恢复 ≤ 10s、吞吐 ≥ 基线 75%、P99 增幅 ≤ 20%；
- oplog、preimage、会话表、写关注等待者、回滚日志、冲突账本均有硬内存上限；
- 未受影响分片全程正常服务。

## 模块

- `rollback_validator/clock.py`：虚拟时钟与事件调度；
- `rollback_validator/oplog.py`：有界 oplog、独立 preimage 窗口、回滚日志、文档存储；
- `rollback_validator/sessions.py`：有界 LRU 会话/重试表与回滚墓碑；
- `rollback_validator/write_concern.py`：有界写关注等待队列；
- `rollback_validator/conflict.py`：显式冲突账本；
- `rollback_validator/member.py`：成员状态机、围栏、写入、回滚分析与恢复；
- `rollback_validator/replicaset.py`：选举、分区、复制 tick、回滚四阶段编排；
- `rollback_validator/client.py`：连接 epoch、重试语义、双分支 outcome 留存；
- `rollback_validator/scenario.py`：端到端分区演练与故障注入；
- `rollback_validator/validator.py`：R1–R13 规则引擎。

## 使用

```bash
python3 -m rollback_validator.cli
python3 -m rollback_validator.cli --json report.json
python3 -m rollback_validator.cli --dual-primary-fault   # 负向故障注入
python3 -m unittest discover -s tests
```

设计细节与需求到规则的完整映射见 [DESIGN.md](DESIGN.md)。
