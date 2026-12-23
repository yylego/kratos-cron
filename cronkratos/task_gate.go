package cronkratos

import (
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/robfig/cron/v3"
)

// wrapRecoverable wraps cmd with a deferred recover that logs the panic via Server.slog.
// AddFunc applies this to scheduled and startup runs when panic catch is enabled.
// wrapRecoverable 给 cmd 包一层 defer recover，通过 Server.slog 记录 panic。
// AddFunc 在启用异常捕获时，将此包装同时用于定时与启动执行。
func (s *Server) wrapRecoverable(spec, name string, cmd func()) func() {
	return func() {
		defer func() {
			if rec := recover(); rec != nil {
				s.slog.Error(
					"cron task panic",
					"spec",
					spec,
					"name",
					name,
					"reason",
					rec,
					"stack",
					string(debug.Stack()),
				)
			}
		}()
		cmd()
	}
}

// overdueGrace is how late a scheduled run has to be to count as overdue; an on-time start lags a few milliseconds
// overdueGrace 是定时执行晚多久算逾期；正常的启动延迟远小于它
const overdueGrace = time.Minute

// overdueWakeCheck is the longest wake check that SkipIfOverdue can go with
// The cron countdown pauses in machine sleep, so without this check a run due once the machine wakes up fires late too
//
// overdueWakeCheck 是配合 SkipIfOverdue 能用的最长唤醒检查周期
// cron 的计时器在机器睡眠时停走，没有它，醒来以后才到点的任务也会晚触发
const overdueWakeCheck = 30 * time.Second

// wrapSkipOverdue drops a scheduled run that starts more than overdueGrace past its due time
// The cron loop answers Entry() once it has recorded Prev, so Prev is the earliest due time of this run
// A sleep can miss multiple due times; the latest one is measured, so an on-time run is not dropped with them
// Round(0) strips the monotonic clock, which stops during sleep and would hide the lateness
// Prev is zero when the job is invoked outside the schedule, and then it just runs
//
// wrapSkipOverdue 丢掉比应跑时间晚了超过 overdueGrace 的定时执行
// cron 循环记好 Prev 以后才应答 Entry()，所以 Prev 是这次执行最早的应跑时间
// 一次睡眠可能错过多个时间点，按最近的那个算，免得正点的也被一起丢掉
// Round(0) 去掉单调时钟读数：它在睡眠时停走，会把迟到藏起来
// 不经调度直接调用任务时 Prev 是零值，这时照常执行
func (s *Server) wrapSkipOverdue(spec, name string, num *cron.EntryID, cmd func()) func() {
	return func() {
		task := s.cron.Entry(*num)
		now := time.Now().Round(0)
		if due := task.Prev.Round(0); !due.IsZero() {
			for next := task.Schedule.Next(due); !next.IsZero() && !next.After(now); next = task.Schedule.Next(next) {
				due = next
			}
			if late := now.Sub(due); late > overdueGrace {
				s.slog.Info(
					"cron overdue task skipped",
					"spec",
					spec,
					"name",
					name,
					"due",
					due,
					"late",
					late,
				)
				return
			}
		}
		cmd()
	}
}

// wrapSkipRunning lets one run of this registration go at a time; a run that comes while one is going logs a skip and returns.
// wrapSkipRunning 让同一注册项同时只跑一次；有一次正在跑时，新来的那次记一条跳过日志后直接返回。
func (s *Server) wrapSkipRunning(spec, name string, cmd func()) func() {
	var active atomic.Pointer[time.Time]
	return func() {
		started := time.Now()
		for {
			if since := active.Load(); since != nil {
				s.slog.Info(
					"cron task skipped",
					"spec",
					spec,
					"name",
					name,
					"elapsed",
					time.Since(*since),
				)
				return
			}
			if active.CompareAndSwap(nil, &started) {
				break
			}
		}
		defer active.Store(nil)
		cmd()
	}
}
