package cronkratos

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/require"
)

func TestTaskGateConcurrent(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			c := cron.New()
			srv := NewServer(c, slog.New(slog.NewTextHandler(io.Discard, nil)))
			entered := make(chan struct{}, 33)
			release := make(chan struct{})
			var cleanup sync.Once
			defer cleanup.Do(func() { close(release) })
			var calls atomic.Int32
			opts := []TaskOption{WithName("sample")}
			if enabled {
				opts = append(opts, SkipIfRunning())
			}
			id, err := srv.AddFunc("0 0 * * *", func(context.Context, *Stage) {
				calls.Add(1)
				entered <- struct{}{}
				<-release
			}, opts...)
			require.NoError(t, err)
			job := c.Entry(id).Job
			var runs sync.WaitGroup
			runs.Go(job.Run)
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("task did not start")
			}
			var attempts sync.WaitGroup
			for range 32 {
				attempts.Go(job.Run)
			}
			done := make(chan struct{})
			go func() { attempts.Wait(); close(done) }()
			if enabled {
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Fatal("overlapping runs did not skip")
				}
				require.EqualValues(t, 1, calls.Load())
			} else {
				for range 32 {
					select {
					case <-entered:
					case <-time.After(time.Second):
						t.Fatal("default task did not allow overlap")
					}
				}
				require.EqualValues(t, 33, calls.Load())
			}
			cleanup.Do(func() { close(release) })
			runs.Wait()
			<-done
			before := calls.Load()
			job.Run()
			require.Equal(t, before+1, calls.Load())
		})
	}
}

func TestTaskGateStartupAndSchedule(t *testing.T) {
	logger, logs := newStableLogs()
	c := cron.New()
	srv := NewServer(c, logger)
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer close(release)
	var calls atomic.Int32
	id, err := srv.AddFunc("0 0 * * *", func(context.Context, *Stage) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
	}, WithOnStartup(), SkipIfRunning(), WithName("sample"))
	require.NoError(t, err)
	go func() { srv.startupRuns[0](); close(done) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("startup task did not run")
	}
	c.Entry(id).Job.Run()
	require.EqualValues(t, 1, calls.Load())
	require.Equal(t, `level=INFO msg="cron task skipped" spec="0 0 * * *" name=sample elapsed=DURATION
`, logs.String())
	// A distinct registration with the same name has its own gate.
	// 同名的不同注册项各有独立门控。
	nextID, err := srv.AddFunc("0 0 * * *", func(context.Context, *Stage) { calls.Add(1) }, SkipIfRunning(), WithName("sample"))
	require.NoError(t, err)
	c.Entry(nextID).Job.Run()
	require.EqualValues(t, 2, calls.Load())
	release <- struct{}{}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("startup task did not complete")
	}
	c.Entry(id).Job.Run()
	require.EqualValues(t, 3, calls.Load())
}

// dueOnce is a schedule with one due time, which the cron loop fires at once since it is past
// dueOnce 是只有一个应跑时间的时间表；这个时间已过，cron 循环会立刻触发
type dueOnce struct {
	due    time.Time
	served atomic.Bool
}

func (s *dueOnce) Next(time.Time) time.Time {
	if s.served.Swap(true) {
		return time.Time{}
	}
	return s.due
}

func (s *dueOnce) Parse(string) (cron.Schedule, error) {
	return s, nil
}

// TestSkipOverdueRun checks a run long past its due time is dropped and logged
// TestSkipOverdueRun 检查早已过了应跑时间的执行被丢掉并记日志
func TestSkipOverdueRun(t *testing.T) {
	logger, logs := newStableLogs()
	c := cron.New(cron.WithParser(&dueOnce{
		due: time.Date(
			2000,
			1,
			1,
			0,
			0,
			0,
			0,
			time.UTC,
		),
	}))
	srv := NewServer(c, logger)
	var calls atomic.Int32
	_, err := srv.AddFunc("past", func(context.Context, *Stage) { calls.Add(1) }, SkipIfOverdue(), WithName("sample"))
	require.NoError(t, err)
	require.Len(t, c.Entries(), 2) // the task and the wake check // 任务和唤醒检查

	require.NoError(t, srv.Start(context.Background()))
	time.Sleep(200 * time.Millisecond)
	require.NoError(t, srv.Stop(context.Background()))

	require.Zero(t, calls.Load())
	require.Equal(t, `level=INFO msg="cron starting"
level=INFO msg="cron overdue task skipped" spec=past name=sample due=2000-01-01T00:00:00.000Z late=DURATION
level=INFO msg="cron stopping" active=[]
level=INFO msg="cron context cancelled" waited=DURATION active=[]
level=INFO msg="cron shutdown complete" waited=DURATION
`, logs.String())
}

// TestTaskGateServerOption checks SkipIfRunning in NewServer gives each task its own gate
// TestTaskGateServerOption 检查 SkipIfRunning 传给 NewServer 后，每个任务各有门控
func TestTaskGateServerOption(t *testing.T) {
	c := cron.New()
	srv := NewServer(c, slog.New(slog.NewTextHandler(io.Discard, nil)), SkipIfRunning())
	var calls atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	id, err := srv.AddFunc("0 0 * * *", func(context.Context, *Stage) {
		calls.Add(1)
		entered <- struct{}{}
		<-release
	})
	require.NoError(t, err)
	var runs sync.WaitGroup
	runs.Go(c.Entry(id).Job.Run)
	<-entered
	c.Entry(id).Job.Run() // skipped, so it returns at once // 被跳过，立即返回
	nextID, err := srv.AddFunc("0 0 * * *", func(context.Context, *Stage) { calls.Add(1) })
	require.NoError(t, err)
	c.Entry(nextID).Job.Run()
	require.EqualValues(t, 2, calls.Load())
	close(release)
	runs.Wait()
}

func TestTaskGatePanicRelease(t *testing.T) {
	logger, logs := newStableLogs()
	c := cron.New()
	srv := NewServer(c, logger, Recoverable())
	var calls int
	id, err := srv.AddFunc("0 0 * * *", func(context.Context, *Stage) {
		calls++
		panic(fmt.Errorf("boom"))
	}, SkipIfRunning(), WithName("panic-case"))
	require.NoError(t, err)
	c.Entry(id).Job.Run()
	c.Entry(id).Job.Run()
	require.Equal(t, 2, calls)
	require.Equal(t, `level=ERROR msg="cron task panic" spec="0 0 * * *" name=panic-case reason=boom stack=STACK
level=ERROR msg="cron task panic" spec="0 0 * * *" name=panic-case reason=boom stack=STACK
`, logs.String())
}
