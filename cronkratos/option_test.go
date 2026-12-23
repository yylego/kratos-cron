package cronkratos_test

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/require"
	"github.com/yylego/erero"
	"github.com/yylego/kratos-cron/cronkratos"
	"github.com/yylego/rese"
)

// TestWithWakeCheck checks the option adds its wake-up job beside the business task
//
// TestWithWakeCheck 检查这个选项在业务任务之外挂上唤醒条目
func TestWithWakeCheck(t *testing.T) {
	c := cron.New(cron.WithSeconds())
	srv := cronkratos.NewServer(c, slog.Default(), cronkratos.WithWakeCheck(time.Minute))

	rese.C1(srv.AddFunc("0 0 2 * * *", func(context.Context, *cronkratos.Stage) {}))

	require.NoError(t, srv.Start(context.Background()))
	require.Len(t, c.Entries(), 2)
	require.NoError(t, srv.Stop(context.Background()))
}

// TestWithOnStartup checks the option in NewServer runs a task at startup, with no task option
//
// TestWithOnStartup 检查这个选项传给 NewServer 后，没带任务选项的任务启动时也跑
func TestWithOnStartup(t *testing.T) {
	srv := cronkratos.NewServer(cron.New(cron.WithSeconds()), slog.Default(), cronkratos.WithOnStartup())

	var fired atomic.Int32
	rese.C1(srv.AddFunc("0 0 0 1 1 *", func(context.Context, *cronkratos.Stage) {
		fired.Add(1)
	}))

	require.NoError(t, srv.Start(context.Background()))
	require.Eventually(t, func() bool { return fired.Load() == 1 }, time.Second, 10*time.Millisecond)
	require.NoError(t, srv.Stop(context.Background()))
}

// TestSkipIfOverdue checks runs on time go on with the option set
//
// TestSkipIfOverdue 检查设了这个选项后，正点的执行照常跑
func TestSkipIfOverdue(t *testing.T) {
	srv := cronkratos.NewServer(cron.New(cron.WithSeconds()), slog.Default(), cronkratos.SkipIfOverdue())

	var fired atomic.Int32
	rese.C1(srv.AddFunc("* * * * * *", func(context.Context, *cronkratos.Stage) {
		fired.Add(1)
	}))

	require.NoError(t, srv.Start(context.Background()))
	time.Sleep(2500 * time.Millisecond)
	require.NoError(t, srv.Stop(context.Background()))

	require.GreaterOrEqual(t, fired.Load(), int32(2))
}

// TestRecoverable checks a task added with Recoverable() gets its panics caught on a Server built without it,
// so the process stays up and the schedule keeps firing
//
// TestRecoverable 检查 Server 不带这个选项时，带 Recoverable() 的 task 发生 panic 也被兜住，进程不崩，调度照常
func TestRecoverable(t *testing.T) {
	srv := cronkratos.NewServer(cron.New(cron.WithSeconds()), slog.Default())

	var fired atomic.Int32
	rese.C1(srv.AddFunc("* * * * * *", func(_ context.Context, _ *cronkratos.Stage) {
		fired.Add(1)
		panic(erero.New("recoverable task panic"))
	}, cronkratos.Recoverable()))

	require.NoError(t, srv.Start(context.Background()))
	time.Sleep(2500 * time.Millisecond)
	require.NoError(t, srv.Stop(context.Background()))

	require.GreaterOrEqual(t, fired.Load(), int32(2))
}
