# SignalFD Delivery Owner Validator

一个零第三方依赖、Python 标准库实现的 **信号交付世代所有权参考模型与验收器**。它在真实 Linux 上使用 `signalfd`、线程信号掩码、`pidfd`/`waitid`、fork 子进程和独立 Worker 进程复现题面中的交接竞态，同时用确定性混沌模型覆盖调度时序。

运行环境为 Linux + Python 3.10+；当前仓库在 Python 3.14.4 / WSL2 上验证。所有测试只使用 `unittest`，不需要安装 pytest 或其他依赖。

## 题面故障与强制约束

| 题面中的事故 | 本项目的强制做法 | 对应证据 |
| --- | --- | --- |
| 旧 Worker 继续消费 `SIGHUP`，新 Worker 收不到重载 | 每个接收世代持有独立 `GenerationId` 和 `DescriptorLease`；交接时先停止并 join 旧 reader，再原子切换 `OwnershipRegistry`，最后启动新 reader | `tests/test_real_signalfd.py`、`scenarios.run_real_ownership_scenario()` |
| 信号掩码变化导致信号落到错误线程或默认处置 | 服务启动时在控制线程阻塞受管信号；新线程继承掩码，reader 线程再次调用 `pthread_sigmask`；所有受管信号在切换期间保持阻塞 | `signalfd_linux.block_thread_signals()`、`reader.SignalReader._run()` |
| 切换间隙到达的信号丢失或被旧世代消费 | 旧 reader 完全退出、旧管线排空后才提交所有权；间隙信号仍在内核 pending 队列中，由新世代 signalfd 读取；测试通过交接钩子在屏障内发送 `SIGHUP` | `test_handoff_gap_and_post_signals_are_delivered_once` |
| 另一个线程捕获 `SIGCHLD` 后把退出通知归属到复用 PID 的新子进程 | `SIGCHLD` 只作为唤醒；唯一 reader 调用 `ChildRegistry.reap_all()`，用 `pidfd` + `waitid(P_PIDFD, WNOHANG)` 回收，并携带单调 `child_id` 和出生世代 | `children.ChildRegistry`、`tests/test_child_identity.py` |
| 迟到写入旧 signalfd 的终止信号被新代次读取，取消/排空顺序反转 | 描述符整数不是身份；每次 I/O 都绑定 generation/incarnation；旧 descriptor 在提交时关闭，旧管线必须先 drain；确定性混沌注入旧世代迟到事件和陈旧描述符检查 | `simulation.DeterministicOwnershipBoard`、`scenarios.run_chaos_scenario()` |
| 待处理信号、等待子进程、Worker 归属、描述符代次无限增长 | 四类状态都有 count + recursive byte 上限；邮箱满时 reader 背压，子进程/Worker/世代表超限 fail-closed 或 FIFO 淘汰 | `limits.ResourceLimits`、`mailbox.BoundedMailbox`、`scenarios.run_resource_limits_scenario()` |
| 切换超过 2 秒、吞吐低于基线 85%、P99 增加超过 10% | 真实交接计时和配对基准写入 JSON 报告；严格验收按 `handoff <= 2s`、`throughput_ratio >= 0.85`、`paired P99 ratio <= 1.10` 判定 | `performance.py`、`artifacts/signalfd-acceptance-report.json` |
| 交接影响无关进程 | 两进程实验室启动一个不参与交接的 peer，在切换前后持续发送 JSON ping；独立 Worker 进程通过 stdin/stdout JSON 协议接受编排 | `process_lab.py`、`worker_lab.py` |

## 核心交接顺序

`SignalDeliveryService.handoff(new_owner_id)` 执行以下顺序：

1. 创建新世代 `GenerationId`、新的非阻塞 `signalfd` 描述符和新的 `SignalPipeline`，但不启动新 reader。
2. 将旧 `OwnerLease` 标记为 `draining`，请求旧 `SignalReader` 停止并在剩余 deadline 内 join。
3. 等待旧 `BoundedMailbox` 排空且 dispatcher 的 `in_flight` 归零，然后停止旧 dispatcher。这保证已经从旧 fd 读出的记录在所有权提交前完成业务回调。
4. 执行测试/编排注入钩子。真实验收用它在屏障内发送一个 `SIGHUP`；生产代码不需要这个钩子。
5. 将活动子进程租约的 `owner_generation` 迁移到新世代。
6. `OwnershipRegistry.commit_handoff()` 在同一把锁内关闭旧 signalfd、把旧世代标记为 closed，并把所有受管信号映射原子指向新世代。
7. 启动新 pipeline 和新 reader。由于信号在所有服务线程中保持阻塞，切换期间的信号仍在内核 pending 集合中，不会丢失，也不会被已停止的旧 reader 读取。

每个 reader 在派发前调用 `registry.require_current(lease, signo)`。旧世代即使残留线程或迟到回调，也会得到 `GenerationFenceError` 并计入 `rejected_by_generation`。

## 信号与子进程语义

### Signalfd 和线程掩码

Linux 的 signalfd 会读取面向调用线程以及整个线程组的 pending 信号。仅在创建 signalfd 的线程设置掩码并不足以保证多线程服务安全，因此本项目在启动服务前阻塞 `SIGHUP`、`SIGTERM`、`SIGCHLD`，并让所有长生命周期线程继承或重新应用同一掩码。服务不安装这些信号的 Python handler，避免另一个线程抢先消费 `SIGCHLD`。

普通标准信号不排队：如果同一个 `SIGHUP` 在已有 pending 记录时再次发送，内核可能合并。本项目对“恰好一次”的表述因此限定为：每条被 signalfd 读出的内核记录只消费一次、只路由给当时的有效世代，并且测试在发送下一个标准信号前等待上一条完成派发。需要突发逐条语义时，应使用 realtime signal 或在业务事件层携带唯一 ID；确定性混沌模型使用带唯一 `delivery_id` 的逻辑事件验证长期序列。

### 子进程归属

每次 fork 后立即：

- 获得父进程 PID；
- 调用 `os.pidfd_open(pid, 0)` 获得绑定原进程的 pidfd；
- 生成单调 `child_id` 和出生世代；
- 尝试读取 `/proc/<pid>/stat` 的 `starttime` 作为 secondary identity；
- 放入带数量和字节上限的 `ChildRegistry`。

收到 `SIGCHLD` 后不直接信任 `ssi_pid`，而是遍历活动租约并调用 `os.waitid(P_PIDFD, pidfd, WNOHANG | WEXITED)`。回收结果生成唯一 `ExitNotice`。即使 PID 数字之后被新子进程复用，旧通知仍携带旧 `child_id`/`pidfd`/出生世代；`route_external_notice()` 会把“旧 PID + 新 child token”判定为 `ChildIdentityError`，而不是挂到新子进程。

## 目录结构

```text
signalfd_delivery_owner_validator/
  errors.py           # 世代、描述符、子进程、资源和交接超时异常
  limits.py           # ResourceLimits、递归字节记账、BoundedRing/BoundedTable
  identity.py         # GenerationId、DescriptorLease、ChildLease、ExitNotice、SignalEvent
  signalfd_linux.py   # ctypes signalfd/sigset、记录解码、线程掩码
  mailbox.py          # count + bytes 双上限的 pending signal 邮箱
  pipeline.py         # reader -> 有界邮箱 -> dispatcher，支持 drain/stop barrier
  reader.py           # 单世代 signalfd selector 线程和世代围栏
  ownership.py        # 唯一 active owner、信号映射、WorkerLease、审计环
  children.py         # pidfd/waitid 回收、PID 复用防护、退出历史
  processes.py        # 最小 fork 子进程工厂
  service.py          # 组合根：start/handoff/spawn_child/close/metrics
  workload.py         # 确定性 CPU 请求负载和所有权 fast path
  performance.py     # 多线程阶段基准 + 同窗口交错 P99/CPU 时间基准
  simulation.py        # 种子化混沌棋盘和 naive 故障对照
  worker_lab.py       # 独立 Worker/Peer 进程入口，JSON Lines 控制协议
  process_lab.py      # 真实双进程重启、HUP、SIGCHLD、peer 延迟实验室
  scenarios.py        # 五类验收场景和聚合报告
  acceptance.py       # JSON 验收报告入口
  cli.py              # acceptance / benchmark / lab / demo 命令
  __main__.py         # python -m 入口
tests/                # 24 个 unittest 回归测试
run_checks.sh         # 编译 + 全部测试 + 严格验收
pyproject.toml        # 包元数据和命令入口
artifacts/            # 验收、基准和进程实验室 JSON 报告
```

## 快速运行

```bash
# 完整检查：编译、24 个测试、58 项严格验收
./run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -v

# 快速验收（减少混沌和基准样本，仍运行真实信号与进程实验室）
python3 -m signalfd_delivery_owner_validator acceptance --quick

# 完整严格验收并写入报告
python3 -m signalfd_delivery_owner_validator acceptance \
  --output artifacts/signalfd-acceptance-report.json

# 性能基准
python3 -m signalfd_delivery_owner_validator benchmark \
  --output artifacts/signalfd-benchmark.json

# 真实两进程实验室
python3 -m signalfd_delivery_owner_validator lab \
  --output artifacts/signalfd-process-lab-report.json
```

## 代码 API 示例

```python
import signal
from signalfd_delivery_owner_validator import SignalDeliveryService

received = []
exits = []
service = SignalDeliveryService(
    owner_id="worker-a",
    signals=(signal.SIGHUP, signal.SIGTERM, signal.SIGCHLD),
    on_signal=received.append,
    on_exit=exits.append,
)
service.start()

service.send_signal(signal.SIGHUP)
child = service.spawn_child(label="example-child", mode="exit")

result = service.handoff("worker-b")
assert result.duration_ns < 2_000_000_000

service.close()
```

交接钩子只用于在屏障内制造确定性的“切换中信号”：

```python
def inject_gap_sighup(service, old_lease, new_lease):
    service.send_signal(signal.SIGHUP)

service.handoff("worker-b", inject=inject_gap_sighup)
```

## 内存上限

默认 `ResourceLimits`：

| 状态 | 数量上限 | 字节上限 |
| --- | ---: | ---: |
| pending signal mailbox | 1024 事件 | 1 MiB |
| waiting child lease | 256 个 | 1 MiB 元数据 |
| worker ownership | 64 个 | 1 MiB 元数据 |
| descriptor/generation records | 256 条 | 1 MiB 元数据 |
| ownership/delivery/exit audit rings | 4096 条 | 8 MiB |
| 交接 deadline | 2.0 s | — |
| 吞吐比下限 | 0.85 | — |
| P99 比值上限 | 1.10 | — |

字节记账使用 `sys.getsizeof` 并递归遍历 `str`、`bytes`、`dict`、`list`、`tuple`、`set` 和 `__dict__`。超大单项会直接触发 `ResourceLimitError`；环形结构在超限时淘汰最旧记录并累计 `evicted/rejected`。`service.memory_usage()` 和各 registry 的 `usage()` 输出真实计数、递归字节和上限。

## 本次验收结果

以下数字来自 `./run_checks.sh` 生成的 `artifacts/signalfd-acceptance-report.json`：

- `unittest`：24/24 通过。
- 严格验收：58/58 检查通过，`ok=true`。
- 真实进程内交接：单次 handoff 约 `0.0041s`，远低于 2 秒；间隙 `SIGHUP` 和切换后 `SIGHUP` 均由新世代收到，delivery ID 唯一，旧世代被围栏。
- 确定性混沌：24 seeds × 28 steps，共 96 次交接、153 个间隙逻辑信号、96 次旧世代迟到事件拒绝、96 次陈旧 descriptor 检查拒绝、76 次 PID 复用尝试被阻止，0 违规。
- 资源边界：信号环、邮箱背压、Worker 表、世代表、等待子进程数量和元数据字节上限共 10 项检查全部通过。
- 性能：多 Worker 阶段吞吐比约 `0.949`（门槛 0.85）；单 Worker 同窗口交错配对 P99 中位比约 `1.016`（门槛 1.10）；线程 CPU 时间 P99 比约 `0.993`。
- 两进程实验室：25/25 检查通过；从旧 Worker drain 到新 Worker 收到 `SIGHUP` 的窗口约 `0.033s`；无关 peer 的 10 次切换后 ping 全部成功，延迟约百微秒到 1 毫秒量级。

`artifacts/signalfd-benchmark.json` 和 `artifacts/signalfd-process-lab-report.json` 保存单独运行的完整指标和事件。共享 CI/开发机上的多线程墙钟尾延迟可能受 GIL、宿主调度和其他并行任务影响，因此性能门禁使用同窗口、交替顺序、单 Worker 配对 P99 中位数；多 Worker 阶段轮次仍保留在报告中作为吞吐和尾延迟遥测。

## 生产集成映射

这个仓库交付的是可执行协议和回归口径，不是对某个既有服务的直接补丁。落到真实服务时：

- 在所有服务线程启动前阻塞受管信号，或使用 `pthread_sigmask`/`signal.pthread_sigmask` 在每个 worker 线程统一设置掩码。
- 为每个重载世代创建独立 signalfd 和 reader；不要让多个线程同时读同一信号集，也不要混用 Python signal handler 与 signalfd 消费同一信号。
- 交接采用“停旧 reader → drain 旧队列 → 原子提交世代 → 关旧 fd → 启动新 reader”的顺序；控制面保存 generation token 和 descriptor incarnation。
- 子进程使用 `pidfd_open`、`waitid(P_PIDFD)` 或等价的进程身份句柄；PID 只作为显示字段，不能作为唯一归属键。
- 有界队列满时停止从 signalfd 读取，让内核 pending 队列形成反压；不要在用户态无限缓存信号或退出通知。
- 滚动重启时由编排器维护当前信号目标 PID/进程组和 owner generation；旧进程 drain 完成并退出后再把 `SIGHUP` 路由到新进程。

本项目仅使用 Python 标准库和 Linux 稳定 ABI；非 Linux 环境下真实 signalfd/进程实验室不可用，但确定性所有权和混沌模型仍可运行。
