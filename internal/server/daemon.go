package server

import (
	"context"
	"time"

	"suika/internal/biz"

	"github.com/go-kratos/kratos/v3/log"
	"github.com/go-kratos/kratos/v3/transport"
)

// stopWaitTimeout 限定取消录制主循环后，Stop 等待其自然排空的最长
// 时间。它覆盖 biz.finishGracePeriod（取消触发的脱离式
// FinishSession/合并工作），并留有余量。
const stopWaitTimeout = 45 * time.Second

var _ transport.Server = (*Daemon)(nil)

type Daemon struct {
	recorder *biz.RecorderUsecase

	cancel context.CancelFunc
	done   chan struct{}
}

func NewDaemon(recorder *biz.RecorderUsecase) *Daemon {
	return &Daemon{recorder: recorder}
}

func (d *Daemon) Start(ctx context.Context) error {
	rctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	d.cancel = cancel
	d.done = done

	go func() {
		defer close(done)
		if err := d.recorder.Run(rctx); err != nil {
			log.Error("recorder ended with error", "err", err)
			return
		}
		log.Info("recorder exited")
	}()

	log.Info("daemon started")
	return nil
}

// Stop 不理会 Kratos 的停机超时（那是给网络连接的），录制收尾以 stopWaitTimeout 为限。
func (d *Daemon) Stop(context.Context) error {
	if d.cancel == nil {
		return nil
	}
	d.cancel()
	select {
	case <-d.done:
		log.Info("daemon stopped")
	case <-time.After(stopWaitTimeout):
		log.Warn("daemon stop timed out, continuing shutdown", "timeout", stopWaitTimeout)
	}
	return nil
}
