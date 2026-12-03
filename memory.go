package memorystore

import (
	"sort"
	"strings"
	"time"
)

// 长期记忆保留期阈值：最近确认时间距当前不小于 7 天（恰好等于也删）。
const sweepThreshold = 604800 * time.Second

// applyFactsLocked 应用一轮提取出的全部事实。一轮的事实要么全部生效
// （能走到这里说明已通过校验、提取未报错），要么此前已整体拒绝。
//
// 同一轮里同一个键出现多次时，按返回顺序后者覆盖前者，只算一次写入：
// 先在本地按键折叠，再把折叠结果逐条落入长期记忆，因此不会增加确认
// 次数，也不会产生历史。
func (s *Store) applyFactsLocked(turn Turn, facts []Fact) {
	collapsed := make(map[memKey]Fact, len(facts))
	var order []memKey
	for _, f := range facts {
		k := memKey{subject: strings.TrimSpace(f.Subject), attribute: strings.TrimSpace(f.Attribute)}
		if _, ok := collapsed[k]; !ok {
			order = append(order, k)
		}
		collapsed[k] = f
	}
	for _, k := range order {
		s.applyOneLocked(k, turn, collapsed[k])
	}
}

// applyOneLocked 应用单条（已按轮内去重的）事实，规则：
//   - 墓碑序号不小于来源序号时，新事实作废（撤回者胜出）；
//   - 已存在事实的来源序号大于新事实时，新事实作废；
//   - 撤回：删除键、清空历史并写下墓碑（键不存在也写）；
//   - 同值：确认次数加 1，最近确认时间与来源序号取较大者，固定标记取或；
//   - 异值：整体替换，原值进入历史（保留最近三个，新的在前）。
func (s *Store) applyOneLocked(k memKey, turn Turn, f Fact) {
	if tb, ok := s.tombstones[k]; ok && tb.seq >= turn.Seq {
		return
	}
	if f.Withdrawn {
		delete(s.memory, k)
		s.tombstones[k] = tombstone{seq: turn.Seq}
		return
	}
	// 序号更大的写入使旧墓碑失效。
	delete(s.tombstones, k)

	value := strings.TrimSpace(f.Value)
	cur, ok := s.memory[k]
	if !ok {
		s.memory[k] = &memEntry{
			value:         value,
			sourceSeq:     turn.Seq,
			lastConfirmed: turn.Timestamp,
			confirmCount:  1,
			pinned:        f.Pinned,
		}
		return
	}
	if cur.sourceSeq > turn.Seq {
		return
	}
	if cur.value == value {
		cur.confirmCount++
		if turn.Timestamp.After(cur.lastConfirmed) {
			cur.lastConfirmed = turn.Timestamp
		}
		if turn.Seq > cur.sourceSeq {
			cur.sourceSeq = turn.Seq
		}
		cur.pinned = cur.pinned || f.Pinned
		return
	}
	// 取值不同：新事实的来源序号、时间与固定标记整体取代旧的。
	cur.history = append([]string{cur.value}, cur.history...)
	if len(cur.history) > 3 {
		cur.history = cur.history[:3]
	}
	cur.value = value
	cur.sourceSeq = turn.Seq
	cur.lastConfirmed = turn.Timestamp
	cur.confirmCount = 1
	cur.pinned = f.Pinned
}

// SetBudget 调整词元预算。负数返回错误；0 清空窗口。调小预算时按与 Add
// 相同的办法挤出轮次，被挤出的多轮按序号从小到大在本次调用中交给提取。
func (s *Store) SetBudget(budget int) error {
	if budget < 0 {
		return errNegativeBudget
	}
	var evicted []Turn
	s.mu.Lock()
	s.budget = budget
	evicted = s.evictLocked()
	for i := range evicted {
		s.queue = append(s.queue, &queuedTurn{turn: evicted[i]})
	}
	s.mu.Unlock()

	s.processQueue()
	return nil
}

// Flush 显式重试待提取队列，再顺带处理队列中新挤出的轮次。
func (s *Store) Flush() {
	s.processQueue()
}

// Sweep 只清理长期记忆：删除最近确认时间距 now 不小于 604800 秒且未固定
// 的事实（恰好等于也删）。窗口、待提取队列与墓碑均不受影响，被清掉的
// 键不留墓碑，其历史随条目一并消失。
func (s *Store) Sweep(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, e := range s.memory {
		if !e.pinned && !now.Before(e.lastConfirmed.Add(sweepThreshold)) {
			delete(s.memory, k)
		}
	}
}

// Window 返回窗口内轮次的副本（按从旧到新的顺序）。
func (s *Store) Window() []Turn {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Turn, len(s.window))
	for i, t := range s.window {
		out[i] = *t
	}
	return out
}

// Facts 按属性名排序返回某主体的当前事实（只读副本）。
func (s *Store) Facts(subject string) []FactInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	subj := strings.TrimSpace(subject)
	var infos []FactInfo
	for k, e := range s.memory {
		if k.subject != subj {
			continue
		}
		infos = append(infos, FactInfo{
			Subject:       k.subject,
			Attribute:     k.attribute,
			Value:         e.value,
			SourceSeq:     e.sourceSeq,
			LastConfirmed: e.lastConfirmed,
			ConfirmCount:  e.confirmCount,
			Pinned:        e.pinned,
		})
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].Attribute < infos[j].Attribute })
	return infos
}

// History 返回某个键的历史：最近三个被替换的取值，新的在前。
func (s *Store) History(subject, attribute string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := memKey{subject: strings.TrimSpace(subject), attribute: strings.TrimSpace(attribute)}
	e, ok := s.memory[k]
	if !ok {
		return nil
	}
	out := make([]string, len(e.history))
	copy(out, e.history)
	return out
}

// Dead 返回死信列表的副本。死信列表只增不减。
func (s *Store) Dead() []Turn {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Turn, len(s.deadLetter))
	copy(out, s.deadLetter)
	return out
}

// Tombstone 返回某键墓碑的来源序号；不存在墓碑时 ok 为 false。
// 供查询与测试使用，墓碑不会过期，只会被序号更大的同键写入作废。
func (s *Store) Tombstone(subject, attribute string) (seq int64, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := memKey{subject: strings.TrimSpace(subject), attribute: strings.TrimSpace(attribute)}
	tb, exists := s.tombstones[k]
	if !exists {
		return 0, false
	}
	return tb.seq, true
}
