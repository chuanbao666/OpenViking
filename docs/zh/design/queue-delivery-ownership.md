# QueueFS 投递与 Work 归属

缓存 QueueFS 每次领取返回不透明 delivery_token。租约保存在队列新增的
delivery_lease HASH，使用 Redis TIME 计时；processing ZSET 的 score 仍是领取时间。
租约默认 30 秒，执行端每 10 秒续租。ACK、retry 和 renew 在 Lua 中同时检查 token、
执行实例、到期时间和 processing 状态；失效回执返回错误。

Work 的 delivery_generation 独立于 Redis，由原生 Store 的 claim 事务分配。
start_work 接收 expected_generation；事务内比较当前值后加一，并把新代次返回给调用者。
SQL 事务提交是 Work 接管生效的边界。执行端只有收到明确结果后才能启动业务；
未知响应不自动重试写入，后续投递重新读取 Work 后接管。

finish、requeue、error、settle、discard 及投递内 Task 结果更新检查相同代次。
已进入 owned 模式的 Work 拒绝缺少归属的结算。用户取消使用原有权威取消接口，
不会伪造执行者代次；取消和已完成任务可以转移清理归属，但不能重新执行业务。

MySQL / PostgreSQL 新建库使用 task_store_init.sql / task_store_postgres_init.sql；
存量库停掉旧 writer 后应用 changes/0002_task_work_delivery_generation.sql，
按配置替换表名前缀。只有一个新增列：BIGINT NOT NULL DEFAULT 0。
SQLite 在写事务中把 user_version=1 升到 2；旧版本不能直接打开新库。
文件 Store 保持进程内一致语义，不宣称本补丁提供跨节点文件 Store 事务。

协议切换需要停止旧领取者并排空或明确交接在途消息。新增 HASH 保持 Redis 原结构兼容，
但没有 receipt 校验的旧 worker 不能与增强 worker 共用队列。
没有租约记录的历史 processing 继续按原 owner heartbeat 回收，不补发有效 token。

SQL 与 Redis 之间没有分布式事务。队列仍是至少一次投递；已经在途的外部副作用不能回滚，
文件与向量副作用仍需稳定 ID、共享锁和幂等处理。HTTP Store / KBS 的能力协商和字段配套
不在 v0.5.7 原生 Store 的本次实现内。

queue_workers.drain_timeout_seconds 默认 30 秒，全部队列共用一个排空截止时间。
停止后不再领取新消息，执行中任务继续续租；截止后取消并等待 handler 清理。
线程清理另共用十秒上限。超时仍有执行者时关闭操作报错，并保留队列和存储，
不能在未知写入仍在进行时宣称安全退出。单并发与多并发使用相同流程。

server.timeout_graceful_shutdown 默认 30 秒，传入单进程及多进程 uvicorn。
该预算用于 HTTP 在途请求，之后 lifespan 才排空 Worker；两者不是同一个计时器。
Pod 的 terminationGracePeriodSeconds 需覆盖摘流、HTTP、Worker 排空与存储关闭，
部署侧不能仅按 HTTP 的 30 秒设置。此分支不修改 Chart。

Session commit 在根消息改写前，将冻结的发布 payload 保存到原 Task.auth，
同时保存稳定 Queue ID 和 Work ID。中断后的恢复扫描先核对归档原文与 Phase 1 标记，
再在原 Session 锁内补齐根改写，保留中断后追加的消息；归档发布锁隔离在线发布者。
队列确认后才写 enqueue_complete_work_ids，未知回执不会把可恢复 Work 提前判失败。
补发复用同一 Queue ID；只有原 Task 仍 pending/running 且发布未完成时才执行。
恢复扫描在 recover 时加载持久记录，并随 queue_worker 角色启动/停止；API 查询不会补投。
