package biz

import (
	"context"
	"sync"
	"time"

	"github.com/go-kratos/kratos/v3/log"
)

const (
	// diskStopReservePercent 是录制目录文件系统保留的全局可用空间比例。
	// 可用空间小于等于总容量的 5% 时停止录制并阻止新会话。
	diskStopReservePercent = 5
	diskStopReserveDivisor = 100 / diskStopReservePercent
)

// StorageState 是录制存储的全局保护状态。
type StorageState int

const (
	StorageStateUnavailable StorageState = iota // 尚未完成检查，或检查失败
	StorageStateReady                           // 空间充足，可以录制
	StorageStateLowSpace                        // 可用空间不足 5%
)

func (s StorageState) String() string {
	switch s {
	case StorageStateReady:
		return "ready"
	case StorageStateLowSpace:
		return "low_space"
	default:
		return "unavailable"
	}
}

// StorageUsage 是 StorageRepo 从录制文件系统读取的原始容量。
type StorageUsage struct {
	TotalBytes     uint64
	AvailableBytes uint64
}

// StorageRepo 读取录制目录所在文件系统的容量信息。
type StorageRepo interface {
	Usage(ctx context.Context) (StorageUsage, error)
}

// StorageSnapshot 是面向录制控制和 API 展示的磁盘状态快照。
type StorageSnapshot struct {
	State            StorageState // 当前磁盘状态，表示是否可录制
	TotalBytes       uint64       // 文件系统总容量
	AvailableBytes   uint64       // 文件系统可用容量
	AvailablePercent float64      // 可用容量占总容量的百分比
	Message          string       // 状态说明或错误信息
	CheckedAt        time.Time    // 最近一次检查时间
}

// Blocked 表示当前是否禁止开始或继续录制。
func (s StorageSnapshot) Blocked() bool {
	return s.State != StorageStateReady
}

// StorageGuard 维护全局磁盘状态，并在阻塞状态变化时唤醒录制监督循环。
// 所有录制房间共享同一个实例，因为容量压力属于整个文件系统而不是单个房间。
type StorageGuard struct {
	repo StorageRepo

	mu          sync.Mutex
	snapshot    StorageSnapshot
	subscribers []chan struct{}
}

func NewStorageGuard(repo StorageRepo) *StorageGuard {
	return &StorageGuard{
		repo: repo,
		snapshot: StorageSnapshot{
			State:   StorageStateUnavailable,
			Message: "disk space has not been checked yet",
		},
	}
}

// Snapshot 返回最近一次检查结果。
func (g *StorageGuard) Snapshot() StorageSnapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.snapshot
}

// CanRecord 是唯一的全局录制门控。
func (g *StorageGuard) CanRecord() bool {
	return !g.Snapshot().Blocked()
}

// Subscribe 订阅阻塞状态变化。信号是合并式的，只表示需要重新读取快照。
func (g *StorageGuard) Subscribe() (<-chan struct{}, func()) {
	wakeup := make(chan struct{}, 1)
	g.mu.Lock()
	g.subscribers = append(g.subscribers, wakeup)
	g.mu.Unlock()

	unsubscribe := func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		for i, sub := range g.subscribers {
			if sub == wakeup {
				g.subscribers = append(g.subscribers[:i], g.subscribers[i+1:]...)
				return
			}
		}
	}
	return wakeup, unsubscribe
}

// probe 读取文件系统容量并判定状态。检查失败按阻塞处理（fail closed）。
func (g *StorageGuard) probe(ctx context.Context) StorageSnapshot {
	snapshot := StorageSnapshot{State: StorageStateUnavailable, CheckedAt: time.Now()}
	usage, err := g.repo.Usage(ctx)
	if err != nil {
		snapshot.Message = "disk space check failed: " + err.Error()
		return snapshot
	}
	if usage.TotalBytes == 0 {
		snapshot.Message = "disk space check returned zero capacity"
		return snapshot
	}

	snapshot.State = StorageStateReady
	snapshot.TotalBytes = usage.TotalBytes
	snapshot.AvailableBytes = usage.AvailableBytes
	snapshot.AvailablePercent = float64(usage.AvailableBytes) / float64(usage.TotalBytes) * 100
	if usage.AvailableBytes <= usage.TotalBytes/diskStopReserveDivisor {
		snapshot.State = StorageStateLowSpace
		snapshot.Message = "available disk space is at or below 5%"
	}
	return snapshot
}

// Refresh 采样一次并更新状态，阻塞状态变化时唤醒订阅者。
func (g *StorageGuard) Refresh(ctx context.Context) StorageSnapshot {
	next := g.probe(ctx)

	g.mu.Lock()
	changed := g.snapshot.State != next.State
	g.snapshot = next
	var subscribers []chan struct{}
	if changed {
		subscribers = append(subscribers, g.subscribers...)
	}
	g.mu.Unlock()

	if changed {
		switch next.State {
		case StorageStateReady:
			log.Info("storage guard ready", "available_percent", next.AvailablePercent)
		case StorageStateLowSpace:
			log.Warn("storage guard blocked recording: low disk space", "available_percent", next.AvailablePercent)
		default:
			log.Error("storage guard blocked recording: disk check unavailable", "err", next.Message)
		}
		for _, sub := range subscribers {
			select {
			case sub <- struct{}{}:
			default:
			}
		}
	}
	return next
}
