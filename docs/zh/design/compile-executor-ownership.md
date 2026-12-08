# Compile 执行归属

保留 compile_tasks/cmp_*.json 和请求格式。每个 task_id 使用独立的记录锁与执行锁，
不把进程内 asyncio.Lock 当成跨副本锁。文件保持原路径，不删除锁文件；
执行者持有 OS 文件锁直到 coroutine 及其清理退出，进程崩溃时释放描述符。

启动扫描跳过有执行者的记录；终态清理先领取执行锁，再在记录锁内复查版本与终态。
重复提交同一 ID 不启动第二个执行者；不同 principal 仍被拒绝。

本机 Linux 多进程测试覆盖并发记录更新和强杀释放。目标 RWX 文件系统必须另行
跨节点验证 flock 互斥与故障释放；本机结果不能作为 JuiceFS/NFS 的跨节点 HA 结论。
不支持旧版无锁 writer 与新版共同修改记录。

重复提交原 task_id 才触发接续：仅恢复无执行者的非终态或 BOT_RESTARTED 中断。
取消、完成及业务失败不复活；重新读取锁内记录，沿用 sanitized_request、principal 和
原 meta（含执行模式），只从当前认证请求取得连接，不保存凭据。接续仍受准入限制。
get_task 与 Runtime status/archive 查询不启动恢复或修改任务记录。

取消方只写 cancelling 意图；持有执行锁的副本每 0.5 秒观察并停止业务，清理结束才写
cancelled。无执行者时取消方必须取得执行锁才能落终态；取消早于 runner 首次调度时不启动
业务。共享记录不可读或消失时执行者停止新副作用，保持原记录的恢复边界。
