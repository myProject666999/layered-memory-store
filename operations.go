package memorystore

import (
	"strings"
	"time"
)

// Add 接收一轮对话和它的时间戳。轮次序号由存储按加入顺序从 1 起分配。
// 时间戳小于上一轮时返回错误，该轮不进窗口也不占序号；相等则接受。
// 加入后窗口总词元超预算，就从最旧的一轮开始挤出直到不超或窗口为空；
// 单独一轮就超预算时，它进窗口后立刻被挤出。
// 被挤出的轮次进入待提取队列，随后在锁外尝试提取，因此本方法不会因为
// Extractor 阻塞而长时间持锁。
func (s *Store) Add(text string, ts time.Time) (int64, error) {
	var evicted []Turn

	s.mu.Lock()
	if s.hasLast && ts.Before(s.lastTime) {
		s.mu.Unlock()
		return 0, errTimestampOrder
	}
	s.nextSeq++
	seq := s.nextSeq
	if !s.hasLast {
		s.lastTime = ts
	} else if ts.After(s.lastTime) {
		s.lastTime = ts
	}
	// ts 与上一轮相等时 lastTime 保持不变，仍然接受本轮。
	s.hasLast = true

	turn := Turn{Seq: seq, Text: text, Timestamp: ts, tokens: CountTokens(text)}
	s.window = append(s.window, &turn)
	s.winTotal += turn.tokens
	evicted = s.evictLocked()
	for i := range evicted {
		s.queue = append(s.queue, &queuedTurn{turn: evicted[i]})
	}
	s.mu.Unlock()

	// 提取在锁外进行；卡住的轮次仍保留在队列里并带 running 标记。
	s.processQueue()
	return seq, nil
}

// evictLocked 从窗口最旧的一轮开始挤出，直到总词元不超预算或窗口为空，
// 返回被挤出的轮次（按序号从小到大）。调用方须持有 mu。
func (s *Store) evictLocked() []Turn {
	var evicted []Turn
	for s.winTotal > s.budget && len(s.window) > 0 {
		oldest := s.window[0]
		s.window = s.window[1:]
		s.winTotal -= oldest.tokens
		evicted = append(evicted, *oldest)
	}
	return evicted
}

// queueIndexLocked 返回某序号在队列中的下标，找不到返回 -1。调用方须持有 mu。
func (s *Store) queueIndexLocked(seq int64) int {
	for i, q := range s.queue {
		if q.turn.Seq == seq {
			return i
		}
	}
	return -1
}

// processQueue 按轮次序号依次处理待提取队列：先重试旧轮次，再处理新轮次。
// 整个扫描过程中不持有 mu——每一轮先在锁内标记 running 并快照，
// 然后在锁外调用 Extractor，最后再持锁落账。这样提取器阻塞时，
// 其他 goroutine 的 Add/Flush/Window 等调用仍可进入临界区。
//
// 取舍说明（重试期间新到轮次如何与旧轮次并存）：
// 新挤出的轮次只是追加到同一条有序队列尾部，与旧轮次并存。每次调用
// 对同一个轮次最多尝试一次（attempted 集合）：失败的轮次留在队列里，
// 等下一次 Add 或 Flush 才重试，而不是在本次调用里紧循环重试；每次
// 扫描都从队头开始，因此旧轮次永远先于新轮次被处理。running 中的轮次
// 会被其他调用跳过，同一轮不会被两个调用同时提取。本次调用期间由并发
// Add 新追加的轮次序号不在 attempted 中，仍会被本次扫描处理到。
func (s *Store) processQueue() {
	attempted := make(map[int64]bool)
	for {
		s.mu.Lock()
		var target *queuedTurn
		for _, q := range s.queue {
			if !q.running && !attempted[q.turn.Seq] {
				target = q
				break
			}
		}
		if target == nil {
			s.mu.Unlock()
			return
		}
		snapshot := target.turn
		target.running = true
		s.mu.Unlock()

		facts, err := s.ext.Extract(snapshot)

		s.mu.Lock()
		idx := s.queueIndexLocked(snapshot.Seq)
		if idx < 0 {
			// 理论上不可达：队列项只在本方法中移除，且 running 期间
			// 其他调用只会跳过它。防御性处理，避免标记泄漏。
			s.mu.Unlock()
			continue
		}
		q := s.queue[idx]
		q.running = false
		attempted[snapshot.Seq] = true

		if err != nil || !validateFacts(facts) {
			// 整轮事实全部不生效：提取报错，或主体/属性去空白后为空，
			// 两种情况按同一种失败处理。失败计数跨调用累计，满三次进死信。
			q.fails++
			if q.fails >= 3 {
				s.deadLetter = append(s.deadLetter, q.turn)
				s.queue = append(s.queue[:idx], s.queue[idx+1:]...)
			}
			s.mu.Unlock()
			continue
		}

		s.applyFactsLocked(q.turn, facts)
		s.queue = append(s.queue[:idx], s.queue[idx+1:]...)
		s.mu.Unlock()
	}
}

// validateFacts 检查一轮的所有事实；任一主体或属性去空白后为空即判失败。
func validateFacts(facts []Fact) bool {
	for _, f := range facts {
		if strings.TrimSpace(f.Subject) == "" || strings.TrimSpace(f.Attribute) == "" {
			return false
		}
	}
	return true
}
