package cronkratos

import "time"

// ServerOption configures a Server during NewServer.
//
// ServerOption 在 NewServer 时配置 Server
type ServerOption interface {
	applyServer(*serverConfig)
}

type serverOptionFunc func(*serverConfig)

func (f serverOptionFunc) applyServer(c *serverConfig) { f(c) }

type serverConfig struct {
	onStartup   bool
	recoverable bool
	skipRunning bool
	skipOverdue bool
	wakeCheck   time.Duration
}

// WithWakeCheck sets how often the schedule looks at the clock, to catch up on runs missed in machine sleep
// Missed runs fire in both cases; this option cuts the wait to one period past waking, which can otherwise be hours
// The period is in whole seconds, at least one; zero (the default) means no check
// Add SkipIfOverdue to drop missed runs instead
//
// WithWakeCheck 设置调度器多久看一次表，用来尽快补上机器睡眠时错过的任务
// 设不设它，错过的任务都会跑；设了在醒来一个周期内跑，不设可能晚几个小时
// 周期按整秒算，最小一秒；零（默认）表示不看
// 错过的不想补跑，配 SkipIfOverdue
func WithWakeCheck(period time.Duration) ServerOption {
	return serverOptionFunc(func(c *serverConfig) { c.wakeCheck = period })
}

// TaskOption tunes a single AddFunc registration (task-scope settings).
//
// TaskOption 配置单个 AddFunc 注册项(任务级)
type TaskOption interface {
	applyTask(*taskConfig)
}

type taskOptionFunc func(*taskConfig)

func (f taskOptionFunc) applyTask(c *taskConfig) { f(c) }

type taskConfig struct {
	onStartup   bool
	recoverable bool
	name        string
	skipRunning bool
	skipOverdue bool
}

type skipOverdueOption struct{}

func (skipOverdueOption) applyServer(c *serverConfig) { c.skipOverdue = true }

func (skipOverdueOption) applyTask(c *taskConfig) { c.skipOverdue = true }

// SkipIfOverdue drops a scheduled run that starts more than one minute past its due time, such as once the machine wakes up
// Without it a missed run fires with no limit on lateness
// It checks once, before the run starts, so a long run is not cut short; WithOnStartup runs are not checked
// A task on a one-minute period, and a task on a shorter one, is not dropped: the latest due time is within the minute
// It adds a 30-second wake check when WithWakeCheck has not set one within 30 seconds
// In AddFunc it covers that task; in NewServer it covers each task
//
// SkipIfOverdue 丢掉比应跑时间晚了超过一分钟的定时执行，如机器睡眠醒来之后
// 不设置时，错过的任务不管晚多久都会跑
// 只在开跑之前判断一次，运行时间长的任务不会被打断；WithOnStartup 的启动执行不检查
// 每分钟或更频繁的任务不会被丢掉：它最近的应跑时间总在一分钟内
// WithWakeCheck 没设更短的周期时，它自动挂一个 30 秒的唤醒检查
// 传给 AddFunc 只管这一个任务；传给 NewServer 管所有任务
func SkipIfOverdue() BothOption {
	return skipOverdueOption{}
}

// WithName sets the business name used in task logs; SkipIfRunning does not use it to match runs.
//
// WithName 设置任务日志中的业务名称，不作为 SkipIfRunning 的互斥键。
func WithName(name string) TaskOption {
	return taskOptionFunc(func(c *taskConfig) { c.name = name })
}

// SkipIfRunning skips overlapping runs of this registration in this process.
// Startup and scheduled runs share the same gate. Active work continues unchanged.
// Runs skipped during active work are not queued. Direct calls to the business
// function bypass this gate. Tasks must join spawned goroutines.
// In AddFunc it covers that task; in NewServer it covers each task, with one gate to each
//
// SkipIfRunning 跳过同一注册项在当前进程内的重叠执行。
// 启动执行和定时执行共用门控，不取消正在运行的任务，也不跨进程互斥。
// 被跳过的执行不排队补跑；直接调用业务函数不经过门控。
// 任务另起 goroutine 时，须等待其结束；不设置本选项时允许重叠执行。
// 传给 AddFunc 只管这一个任务；传给 NewServer 管所有任务，各用各的门控
func SkipIfRunning() BothOption {
	return skipRunningOption{}
}

type skipRunningOption struct{}

func (skipRunningOption) applyServer(c *serverConfig) { c.skipRunning = true }

func (skipRunningOption) applyTask(c *taskConfig) { c.skipRunning = true }

// BothOption works in NewServer and in AddFunc
//
// BothOption 在 NewServer 和 AddFunc 两处都能传
type BothOption interface {
	ServerOption
	TaskOption
}

type onStartupOption struct{}

func (onStartupOption) applyServer(c *serverConfig) { c.onStartup = true }

func (onStartupOption) applyTask(c *taskConfig) { c.onStartup = true }

// WithOnStartup also runs the task once when Server.Start() is invoked,
// in addition to the standard cron schedule.
// Triggered in its own goroutine.
// In AddFunc it covers that task; in NewServer it covers each task, so each restart runs the whole set
//
// Use case: a 2am sweep task that should also run on each boot to drain
// unfinished work / refresh metadata. Same business function reused on both
// scheduled and startup runs.
//
// WithOnStartup 让任务除了按 cron 表达式调度,Server.Start() 时也异步跑一次
// 内部用独立 goroutine
// 传给 AddFunc 只管这一个任务；传给 NewServer 管所有任务，每次重启它们都会跑一遍
//
// 适用场景:每日采集任务同时也想"每次启动跑一次"(断点续爬 / 刷元数据)
// 同一个业务函数同时承担定时任务和启动跑一次,不用写两份
func WithOnStartup() BothOption {
	return onStartupOption{}
}

// Recoverable marks tasks as recoverable - panics during execution are
// caught via a deferred recover, logged through Server.slog, and the process
// continues. Without it a task runs raw, so its panic crashes the process
// (matching the Kratos gRPC/HTTP "recover is opt-in" convention).
// In AddFunc it covers that task; in NewServer it covers each task
//
// Recoverable 把任务标记为"可恢复" - 执行中 panic 被 defer recover 捕获、
// 通过 Server.slog 打日志,进程继续。不传时任务裸跑,panic 会让进程崩
// (对齐 Kratos gRPC/HTTP 的 "recover 是 opt-in" 习惯)
// 传给 AddFunc 只管这一个任务；传给 NewServer 管所有任务
func Recoverable() BothOption {
	return recoverableOption{}
}

type recoverableOption struct{}

func (recoverableOption) applyServer(c *serverConfig) { c.recoverable = true }

func (recoverableOption) applyTask(c *taskConfig) { c.recoverable = true }
