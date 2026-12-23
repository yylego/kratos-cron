// Package cronkratos integrates robfig/cron with the Kratos framework.
//
// Wraps cron as a Kratos transport.Server with:
//   - clean shutdown: finish protected steps, request ctx cancellation, then await task completion
//   - opt-in panic catch via Recoverable(), at task scope / service scope
//   - one-shot startup execution declared at task scope via AddFunc(..., WithOnStartup())
//   - read-lock aid that lets business tasks coordinate with shutdown
//   - opt-in WithWakeCheck(period): runs missed in machine sleep fire within one period of waking
//   - opt-in SkipIfOverdue(): drop runs more than one minute past due
//
// Task panic logs use the supplied slog instance. The underlying cron instance
// keeps its own logging and chain configuration.
//
// Sample pattern:
//
//	c := cron.New(
//	    cron.WithSeconds(),
//	    cron.WithLocation(time.FixedZone("CST", 8*60*60)),
//	)
//	srv := cronkratos.NewServer(c, slog)
//
//	// Bind a 2am task that should also run once at startup,
//	// with panic catch so transient bugs do not crash the service.
//	// stage.Do holds the read-lock, so Stop waits on fn to return and then cancels ctx.
//	rese.C1(srv.AddFunc("0 0 2 * * *", func(ctx context.Context, stage *cronkratos.Stage) {
//	    stage.Do(ctx, func(ctx context.Context) {
//	        // business logic
//	    })
//	}, cronkratos.WithOnStartup(), cronkratos.Recoverable()))
//
//	// Bind a 3am task that runs just on schedule, no panic catch, no lock-coordination needed
//	rese.C1(srv.AddFunc("0 0 3 * * *", func(ctx context.Context, stage *cronkratos.Stage) { ... }))
//
// Else set service-side panic catch once and skip task-scope Recoverable():
//
//	srv := cronkratos.NewServer(c, slog, cronkratos.Recoverable())
//
// cronkratos:把 robfig/cron 跟 Kratos 框架集成
//
// 包成 Kratos transport.Server,提供:
//   - 优雅退出:等当前关键段完成,取消 ctx,再等任务返回
//   - panic 兜底通过 Recoverable() 显式启用，可配单个任务或整个服务
//   - 启动跑一次:在 AddFunc 时通过 WithOnStartup() 选项声明,task 粒度配置
//   - 读锁配合 — 业务任务持读锁可跟 Stop 协调
//   - 按需开启 WithWakeCheck(周期)：机器睡眠中错过的任务，醒来一个周期内触发
//   - 按需开启 SkipIfOverdue()：晚了超过一分钟的任务丢掉不跑
//
// 任务异常日志使用传入的 slog；底层 cron 的日志和执行链仍由调用方配置。
//
// 典型用法:
//
//	c := cron.New(
//	    cron.WithSeconds(),
//	    cron.WithLocation(time.FixedZone("CST", 8*60*60)),
//	)
//	srv := cronkratos.NewServer(c, slog)
//
//	// 注册一个每天跑的任务,启动时也跑一次,带 panic 兜底防止偶发 bug 让进程崩
//	// stage.Do 持读锁,Stop 会等 fn 返回再 cancel ctx
//	rese.C1(srv.AddFunc("0 0 2 * * *", func(ctx context.Context, stage *cronkratos.Stage) {
//	    stage.Do(ctx, func(ctx context.Context) {
//	        // 业务逻辑
//	    })
//	}, cronkratos.WithOnStartup(), cronkratos.Recoverable()))
//
//	// 注册一个只按时间表跑的任务,不带 panic 兜底,也不需要跟 Stop 协调加锁
//	rese.C1(srv.AddFunc("0 0 3 * * *", func(ctx context.Context, stage *cronkratos.Stage) { ... }))
//
//	// 或者构造时声明一次,每个 task 就无需单独声明:
//	srv := cronkratos.NewServer(c, slog, cronkratos.Recoverable())
package cronkratos

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/yylego/erero"
)

// Server is a Kratos transport.Server wrapping a cron schedule.
// Construct via NewServer; do not zero-initialise.
// Bind tasks before Start. Each instance supports one start/stop cycle.
// Start and Stop are serialized; once stopped, an instance cannot restart.
//
// Server 是 Kratos transport.Server,封装 cron 调度器
// 用 NewServer 构造,不要零值初始化
// 启动前完成任务注册；每个实例使用一次启动与停止流程。
// Start 和 Stop 内部串行协调；停止后不再启动。
type Server struct {
	cron        *cron.Cron
	ctx         context.Context
	cancel      context.CancelFunc
	mutex       *sync.RWMutex
	slog        *slog.Logger
	startupRuns []func() // tasks that run once at Server.Start() // 启动时跑一次的任务
	startupDone sync.WaitGroup
	lifecycle   sync.Mutex
	started     bool
	stopped     bool
	onStartup   bool   // service-side default startup run flag // 服务级默认启动执行开关
	recoverable bool   // service-side default panic catch flag // 服务级默认 recover 开关
	skipRunning bool   // service-side default overlap skip flag // 服务级默认重叠跳过开关
	skipOverdue bool   // service-side default overdue skip flag // 服务级默认逾期跳过开关
	promptWake  bool   // a wake check short enough for the overdue check is in place // 已挂上够短的唤醒检查
	stage       *Stage // shared lock-stage aid injected into each AddFunc cmd // 注入到每个 task 的锁阶段辅助
	activeMutex sync.Mutex
	active      map[*activeRun]struct{} // runs in progress, reported while Stop waits // 正在执行的任务，Stop 等待时报出
	stopping    bool                    // activeMutex guards it // 由 activeMutex 保护
}

// NewServer constructs a Server wrapping the supplied cron instance.
// Construct the cron instance with the required options
// (cron.WithSeconds / cron.WithLocation / cron.WithChain / cron.WithParser)
// before passing it in. The supplied *slog.Logger backs the Server lifecycle
// logs (start, stop, panic catch); Kratos v3 provides this via log.NewLogger.
//
// NewServer 构造 Server,封装传入的 cron 实例
// 业务侧自己 cron.New(...)(用 cron.WithSeconds / cron.WithLocation / cron.WithChain
// / cron.WithParser 等任何 cron 选项),再传进来
// 传入的 *slog.Logger 承载 Server 生命周期日志(启动、停止、panic 兜底);Kratos v3 可通过 log.NewLogger 构造。
func NewServer(c *cron.Cron, slog *slog.Logger, opts ...ServerOption) *Server {
	cfg := &serverConfig{}
	for _, opt := range opts {
		opt.applyServer(cfg)
	}

	if cfg.wakeCheck > 0 {
		scheduleWakeCheck(c, cfg.wakeCheck)
	}

	ctx, cancel := context.WithCancel(context.Background())
	mutex := &sync.RWMutex{}
	return &Server{
		cron:        c,
		ctx:         ctx,
		cancel:      cancel,
		mutex:       mutex,
		slog:        slog,
		startupRuns: nil,
		onStartup:   cfg.onStartup,
		recoverable: cfg.recoverable,
		skipRunning: cfg.skipRunning,
		skipOverdue: cfg.skipOverdue,
		promptWake:  cfg.wakeCheck > 0 && cfg.wakeCheck <= overdueWakeCheck,
		stage:       NewStage(mutex.RLocker()),
		active:      map[*activeRun]struct{}{},
	}
}

// scheduleWakeCheck adds a blank job; each firing makes the cron loop read the clock once more
// scheduleWakeCheck 挂一个空任务；它每触发一次，cron 循环就重新看一次时间
func scheduleWakeCheck(c *cron.Cron, period time.Duration) {
	c.Schedule(cron.Every(period), cron.FuncJob(func() {}))
}

// AddFunc registers a function with the cron schedule.
//
// Settings controlled via options (each opt-in, no implicit defaults):
//   - Recoverable() wraps this task with deferred recover (panic -> log + survive)
//   - WithOnStartup() also runs the task once at Server.Start()
//   - WithName(name) includes a business name in panic and skip logs
//   - SkipIfRunning() skips a new run while this registration is active
//   - SkipIfOverdue() drops a scheduled run more than one minute past due
//
// Note: Recoverable(), SkipIfRunning(), SkipIfOverdue() and WithOnStartup()
// passed to NewServer apply to each task added through this method.
//
// Returns cron.EntryID plus the spec-parsing error from the underlying cron
// package. The startup run (when present) is deferred to Server.Start().
//
// AddFunc 注册定时任务，选项控制行为(全部 opt-in,没有隐式默认):
//   - Recoverable() 给这个 task 包 defer recover(panic -> 打日志 + 不崩进程)
//   - WithOnStartup() 让 Server.Start() 时也跑一次
//   - WithName(name) 在异常与跳过日志中包含业务名称
//   - SkipIfRunning() 在本注册项仍运行时跳过新一次触发
//   - SkipIfOverdue() 丢掉晚了超过一分钟的定时执行
//
// 注:Recoverable()、SkipIfRunning()、SkipIfOverdue()、WithOnStartup() 传给 NewServer 时,
// 作用于通过本方法注册的所有 task
//
// 返回 cron.EntryID 和 spec 解析错误(底层 cron 库返回)
// 启动跑一次的部分(如有)推迟到 Server.Start() 触发
func (s *Server) AddFunc(spec string, cmd func(ctx context.Context, stage *Stage), opts ...TaskOption) (cron.EntryID, error) {
	cfg := &taskConfig{}
	for _, opt := range opts {
		opt.applyTask(cfg)
	}

	// Adapt cmd(ctx, *Stage) to cron's func() signature via a closure that binds
	// Server's ctx plus the shared stage instance. When Recoverable() has been
	// set, on the task / on the service, wrap the closure with deferred recover. The same runFunc is reused on the cron schedule plus
	// on the startup invocation (when WithOnStartup is set).
	//
	// 通过闭包把 cmd(ctx, *Stage) 适配成 cron 要求的 func() — 绑定 Server 的 ctx 和共享 stage 实例
	// 任务级或服务级配置 Recoverable() 时,给闭包包一层 defer recover
	// 同一个 runFunc 同时用于 cron 调度和启动时跑一次
	runFunc := func() {
		if s.ctx.Err() != nil {
			return
		}
		cmd(s.ctx, s.stage)
	}
	runFunc = s.wrapActive(spec, cfg.name, runFunc)
	if s.recoverable || cfg.recoverable {
		runFunc = s.wrapRecoverable(spec, cfg.name, runFunc)
	}
	if s.skipRunning || cfg.skipRunning {
		runFunc = s.wrapSkipRunning(spec, cfg.name, runFunc)
	}

	// The overdue check applies to scheduled runs; a startup run has no due time
	// 逾期检查只管定时执行；启动执行没有应跑时间
	var num cron.EntryID
	scheduled := runFunc
	if s.skipOverdue || cfg.skipOverdue {
		scheduled = s.wrapSkipOverdue(spec, cfg.name, &num, runFunc)
	}

	num, err := s.cron.AddFunc(spec, scheduled)
	if err != nil {
		return 0, erero.WithMessage(err, "add cron function")
	}

	// The overdue check must not drop runs due once the machine wakes up, so it needs a short wake check
	// 逾期检查不能丢掉醒来以后才到点的任务，所以要配一个短周期的唤醒检查
	if (s.skipOverdue || cfg.skipOverdue) && !s.promptWake {
		scheduleWakeCheck(s.cron, overdueWakeCheck)
		s.promptWake = true
	}

	if s.onStartup || cfg.onStartup {
		s.startupRuns = append(s.startupRuns, runFunc)
	}

	return num, nil
}

// Start implements Kratos transport.Server.
// Starts the cron schedule then triggers each WithOnStartup task in goroutines.
//
// Each startupRuns item is the (perhaps wrapped) runFunc from AddFunc - when
// Recoverable() is set on the task / on the Server, it has the
// panic catch baked in, so Start does not add an extra defer recover here.
// Tasks without panic catch propagate panics to the goroutine edge as is standard.
//
// Start 实现 Kratos transport.Server
// 启动 cron 调度,然后异步触发每个 WithOnStartup 任务
//
// startupRuns 中的每项是 AddFunc 中(可能已包装的)runFunc - 任务或 Server 配置 Recoverable()
// 就已经有 panic 兜底,Start 不再加额外 defer recover。其他 task panic 按 goroutine 默认行为传播
func (s *Server) Start(_ context.Context) error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	if s.started || s.stopped {
		return nil
	}
	s.started = true
	s.slog.Info("cron starting")
	s.cron.Start()

	for _, fn := range s.startupRuns {
		s.startupDone.Go(fn)
	}

	if n := len(s.startupRuns); n > 0 {
		s.slog.Info("cron triggered startup tasks", "count", n)
	}
	return nil
}

// Stop stops scheduling, awaits active Stage.Do calls, cancels the task context,
// then awaits scheduled and startup runs, including deferred work.
// The supplied deadline does not cut this wait short. Tasks must observe cancellation
// between protected steps; Stop must not be called from a task it waits on.
// Tasks must join detached goroutines before returning.
// While waiting, Stop logs the active runs (name, else spec, plus elapsed time)
// at the start, on cancellation, on each run exit and once each awaitReportDuration,
// so even a forced termination leaves the task that held up shutdown in the logs.
//
// Stop 停止调度,等当前 Stage.Do 完成后取消任务上下文,再等定时和启动任务及其 defer 完成。
// 传入的期限不会提前结束等待;业务须在步骤之间响应取消,不能在任务内部调用 Stop。
// 任务自行启动的 goroutine 须由任务等待完成后再返回;强制结束进程无法保证收尾。
// 等待期间在开始、取消上下文、每个任务退出时以及每隔 awaitReportDuration 记录仍在执行的任务
// (业务名，没有则用 spec，附已运行时长)，被强制结束时也能看出是谁拖住了关停。
func (s *Server) Stop(_ context.Context) error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	if s.stopped {
		return nil
	}
	s.stopped = true
	begin := time.Now()
	s.activeMutex.Lock()
	s.stopping = true
	s.activeMutex.Unlock()
	s.slog.Info("cron stopping", "active", s.activeRuns())

	stopCtx := s.cron.Stop()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		s.mutex.Lock()
		s.cancel()
		s.mutex.Unlock()
		s.slog.Info("cron context cancelled", "waited", time.Since(begin), "active", s.activeRuns())
		<-stopCtx.Done()
		s.startupDone.Wait()
	}()

	pulse := time.NewTicker(awaitReportDuration)
	defer pulse.Stop()
	for {
		select {
		case <-finished:
			s.slog.Info("cron shutdown complete", "waited", time.Since(begin))
			return nil
		case <-pulse.C:
			s.slog.Info("cron awaiting tasks", "waited", time.Since(begin), "active", s.activeRuns())
		}
	}
}
