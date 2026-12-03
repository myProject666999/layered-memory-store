// Package memorystore 实现对话记忆的分层存储：
// 短期窗口（按词元预算淘汰轮次）、待提取队列（失败重试、死信）、
// 长期记忆（按主体+属性保存当前事实、历史、墓碑与固定标记）。
// 仅依赖 Go 标准库。
package memorystore

import (
	"sync"
	"time"
)

// Fact 是 Extractor 从一轮对话中提取出的一条事实。
type Fact struct {
	Subject   string // 主体，去掉首尾空白后为空则该轮整体报错
	Attribute string // 属性，去掉首尾空白后为空则该轮整体报错
	Value     string // 取值，存储与比较时去掉首尾空白，允许为空字符串
	Pinned    bool   // 固定标记：只保护事实不被 Sweep 遗忘
	Withdrawn bool   // 撤回标记：删除该键并留下带序号的墓碑
}

// Turn 是窗口中的一轮对话。Token 数由存储在加入时按 CountTokens 计算。
type Turn struct {
	Seq       int64
	Text      string
	Timestamp time.Time
	tokens    int
}

// FactInfo 是长期记忆中一条当前事实的只读视图。
type FactInfo struct {
	Subject       string
	Attribute     string
	Value         string
	SourceSeq     int64
	LastConfirmed time.Time
	ConfirmCount  int64
	Pinned        bool
}

// Extractor 由调用方提供，把被挤出窗口的轮次转换为若干事实。
// 返回 error 时该轮事实全部不生效，轮次留在待提取队列等待重试。
type Extractor interface {
	Extract(turn Turn) ([]Fact, error)
}

// ExtractorFunc 让普通函数满足 Extractor 接口。
type ExtractorFunc func(turn Turn) ([]Fact, error)

func (f ExtractorFunc) Extract(turn Turn) ([]Fact, error) { return f(turn) }

// memKey 以主体加属性为键；不同主体的同名属性互不影响。
type memKey struct {
	subject   string
	attribute string
}

// memEntry 是长期记忆里一条当前事实的完整内部状态。
type memEntry struct {
	value         string
	sourceSeq     int64
	lastConfirmed time.Time // 取来源轮次时间戳
	confirmCount  int64
	pinned        bool
	history       []string // 最近三个被替换的取值，新的在前
}

// tombstone 记录一次撤回。墓碑不会过期，只会被序号更大的同键写入作废。
type tombstone struct {
	seq int64
}

// queuedTurn 是待提取队列里的一轮。
type queuedTurn struct {
	turn    Turn
	fails   int  // 累计提取失败次数
	running bool // 某次调用正在提取该轮时置位，其他调用的重试跳过它
}

// Store 是分层存储。一个实例可被多个 goroutine 并发使用。
//
// 并发设计的关键取舍：主锁 mu 只保护内存状态，Extractor 在锁外执行，
// 因此提取器被测试卡住时，其他 goroutine 的 Add 与 Window 仍能返回；
// 卡住的轮次以 running 标记保留在队列中（不丢失），放行后照常提取。
type Store struct {
	ext Extractor
	mu  sync.Mutex

	budget   int // 词元预算
	window   []*Turn
	winTotal int // 窗口当前总词元

	nextSeq  int64 // 下一轮的序号，从 1 起分配
	lastTime time.Time
	hasLast  bool

	queue      []*queuedTurn // 待提取队列，按轮次序号有序
	deadLetter []Turn        // 死信列表，只增不减
	memory     map[memKey]*memEntry
	tombstones map[memKey]tombstone
}

// New 创建存储；budget 为负返回错误。
func New(ext Extractor, budget int) (*Store, error) {
	if budget < 0 {
		return nil, errNegativeBudget
	}
	return &Store{
		ext:        ext,
		budget:     budget,
		memory:     make(map[memKey]*memEntry),
		tombstones: make(map[memKey]tombstone),
	}, nil
}
