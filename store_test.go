package memorystore

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// ---------- 确定性提取器替身 ----------

type callScript struct {
	err   error
	facts []Fact
}

type stubExtractor struct {
	mu         sync.Mutex
	scripts    map[int64][]callScript
	calls      map[int64]int
	release    map[int64]chan struct{} // 非 nil 且达到 blockAfter 次数时，该轮提取阻塞等待通道关闭
	blockAfter map[int64]int           // 从第几次调用（含）开始阻塞
	entered    map[int64]chan struct{} // 进入阻塞时关闭，供测试同步
}

func newStub() *stubExtractor {
	return &stubExtractor{
		scripts:    make(map[int64][]callScript),
		calls:      make(map[int64]int),
		release:    make(map[int64]chan struct{}),
		blockAfter: make(map[int64]int),
		entered:    make(map[int64]chan struct{}),
	}
}

func (e *stubExtractor) Extract(t Turn) ([]Fact, error) {
	e.mu.Lock()
	n := e.calls[t.Seq]
	e.calls[t.Seq] = n + 1
	if ch, ok := e.release[t.Seq]; ok && n+1 >= e.blockAfter[t.Seq] {
		if sig, ok := e.entered[t.Seq]; ok {
			close(sig)
		}
		e.mu.Unlock()
		<-ch
		e.mu.Lock()
	}
	scr, ok := e.scripts[t.Seq]
	e.mu.Unlock()

	if !ok || len(scr) == 0 {
		return nil, nil
	}
	if n >= len(scr) {
		// 脚本用尽后回退到最后一条：最后一条是错误就持续报错（用于
		// “连续失败到死信”脚本），是成功结果就持续返回成功。
		n = len(scr) - 1
	}
	return scr[n].facts, scr[n].err
}

func (e *stubExtractor) callCount(seq int64) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls[seq]
}

func uFact(attr, val string, pinned, withdrawn bool) Fact {
	return Fact{Subject: "用户", Attribute: attr, Value: val, Pinned: pinned, Withdrawn: withdrawn}
}

func findFact(infos []FactInfo, attr string) (FactInfo, bool) {
	for _, info := range infos {
		if info.Attribute == attr {
			return info, true
		}
	}
	return FactInfo{}, false
}

// 验收数据中的六轮文本与时间戳。
var acceptanceTexts = []string{
	"我叫李明，现在住在上海。",
	"好的，李明，已记下。",
	"我下个月搬到北京，对花生过敏，请一直记住。",
	"收到：城市改为北京，花生过敏已标记。",
	"订一张周五去深圳的票。",
	"周五有两个航班，要早班吗？",
}

var acceptanceTimes = []int64{1000, 1060, 2000, 2060, 3000, 3060}

func addAcceptanceTurns(t *testing.T, s *Store, from, to int) {
	t.Helper()
	for i := from; i <= to; i++ {
		if _, err := s.Add(acceptanceTexts[i-1], time.Unix(acceptanceTimes[i-1], 0)); err != nil {
			t.Fatalf("Add turn %d: %v", i, err)
		}
	}
}

// ---------- 词元计数 ----------

func TestCountTokensAcceptanceTexts(t *testing.T) {
	want := []int{12, 10, 21, 18, 11, 13}
	for i, text := range acceptanceTexts {
		if got := CountTokens(text); got != want[i] {
			t.Errorf("turn %d: CountTokens(%q) = %d, want %d", i+1, text, got, want[i])
		}
	}
	total := 0
	for _, n := range want {
		total += n
	}
	if total != 85 {
		t.Fatalf("total tokens = %d, want 85", total)
	}
}

func TestCountTokensRules(t *testing.T) {
	cases := []struct {
		text string
		want int
	}{
		{"", 0},
		{"   \t\n", 0},  // ASCII 空白不记
		{"　", 0},        // 全角空格是非 ASCII 空白，不记
		{"abcd", 1},     // 满四个记 1
		{"abcde", 2},    // 尾部不满四个也记 1
		{"a", 1},        // 单字符一段
		{"abcd1234", 2}, // 连续 8 个字母数字
		{"ab cd", 2},    // 两段
		{"!", 1},        // ASCII 标点各记 1
		{"，。！", 3},      // 非 ASCII 标点各记 1
		{"a!b", 3},      // 字母段被标点打断：1+1+1
		{"李明", 2},       // 汉字各记 1
		{"李明 ab", 3},    // 2 个汉字 + 一段 2 字符
		{"café", 2},     // c,a,f 为一段记 1，é 是非 ASCII 记 1
	}
	for _, c := range cases {
		if got := CountTokens(c.text); got != c.want {
			t.Errorf("CountTokens(%q) = %d, want %d", c.text, got, c.want)
		}
	}
}

// ---------- 主验收场景：预算 30，逐轮加入 ----------

func TestMainScenarioIncremental(t *testing.T) {
	stub := newStub()
	errBoom := errors.New("extractor boom")
	// 第一轮：前两次报错，第三次返回姓名与城市。
	stub.scripts[1] = []callScript{
		{err: errBoom},
		{err: errBoom},
		{facts: []Fact{uFact("姓名", "李明", false, false), uFact("城市", "上海", false, false)}},
	}
	// 第三轮：城市北京 + 固定的花生过敏。
	stub.scripts[3] = []callScript{
		{facts: []Fact{uFact("城市", "北京", false, false), uFact("过敏", "花生", true, false)}},
	}
	// 第四轮：城市北京。
	stub.scripts[4] = []callScript{
		{facts: []Fact{uFact("城市", "北京", false, false)}},
	}

	s, err := New(stub, 30)
	if err != nil {
		t.Fatal(err)
	}

	addAcceptanceTurns(t, s, 1, 1)
	if w := s.Window(); len(w) != 1 || w[0].Seq != 1 {
		t.Fatalf("after turn 1: window = %+v", w)
	}

	addAcceptanceTurns(t, s, 2, 2)
	if w := s.Window(); len(w) != 2 || w[0].Seq != 1 || w[1].Seq != 2 {
		t.Fatalf("after turn 2: window = %+v", w)
	}

	// 加入第三轮：挤出第一、第二轮，窗口只剩第三轮；第一轮报错一次入队。
	addAcceptanceTurns(t, s, 3, 3)
	if w := s.Window(); len(w) != 1 || w[0].Seq != 3 {
		t.Fatalf("after turn 3: window seqs = %+v", w)
	}
	if stub.callCount(1) != 1 {
		t.Fatalf("turn 1 extraction calls = %d, want 1", stub.callCount(1))
	}
	if got := s.Facts("用户"); len(got) != 0 {
		t.Fatalf("facts before turn 1 succeeds = %+v", got)
	}

	// 加入第四轮：第一轮重试再次报错；第三轮被提取。
	addAcceptanceTurns(t, s, 4, 4)
	if w := s.Window(); len(w) != 1 || w[0].Seq != 4 {
		t.Fatalf("after turn 4: window = %+v", w)
	}
	if stub.callCount(1) != 2 {
		t.Fatalf("turn 1 calls = %d, want 2", stub.callCount(1))
	}
	city, ok := findFact(s.Facts("用户"), "城市")
	if !ok || city.Value != "北京" || city.SourceSeq != 3 || city.ConfirmCount != 1 ||
		!city.LastConfirmed.Equal(time.Unix(2000, 0)) {
		t.Fatalf("city after turn 4 = %+v ok=%v", city, ok)
	}
	allergy, ok := findFact(s.Facts("用户"), "过敏")
	if !ok || allergy.Value != "花生" || !allergy.Pinned || allergy.SourceSeq != 3 {
		t.Fatalf("allergy after turn 4 = %+v ok=%v", allergy, ok)
	}

	// 加入第五轮：第一轮重试成功；姓名写入，城市上海因来源序号小被作废。
	addAcceptanceTurns(t, s, 5, 5)
	if w := s.Window(); len(w) != 2 || w[0].Seq != 4 || w[1].Seq != 5 {
		t.Fatalf("after turn 5: window = %+v", w)
	}
	if stub.callCount(1) != 3 {
		t.Fatalf("turn 1 calls = %d, want 3", stub.callCount(1))
	}
	name, ok := findFact(s.Facts("用户"), "姓名")
	if !ok || name.Value != "李明" || name.SourceSeq != 1 ||
		!name.LastConfirmed.Equal(time.Unix(1000, 0)) || name.ConfirmCount != 1 {
		t.Fatalf("name = %+v ok=%v", name, ok)
	}
	city, _ = findFact(s.Facts("用户"), "城市")
	if city.Value != "北京" || city.SourceSeq != 3 {
		t.Fatalf("city must stay 北京/seq3, got %+v", city)
	}

	// 加入第六轮：第四轮被提取，城市确认次数变 2，最近确认时间 2060。
	addAcceptanceTurns(t, s, 6, 6)
	if w := s.Window(); len(w) != 2 || w[0].Seq != 5 || w[1].Seq != 6 {
		t.Fatalf("after turn 6: window = %+v", w)
	}
	city, _ = findFact(s.Facts("用户"), "城市")
	if city.Value != "北京" || city.ConfirmCount != 2 || city.SourceSeq != 4 ||
		!city.LastConfirmed.Equal(time.Unix(2060, 0)) {
		t.Fatalf("city after turn 6 = %+v", city)
	}
	if h := s.History("用户", "城市"); len(h) != 0 {
		t.Fatalf("city history must be empty, got %v", h)
	}

	// SetBudget(15)：第五轮被挤出（无事实），窗口剩第六轮（13 词元）。
	if err := s.SetBudget(15); err != nil {
		t.Fatal(err)
	}
	if w := s.Window(); len(w) != 1 || w[0].Seq != 6 {
		t.Fatalf("after SetBudget(15): window = %+v", w)
	}
	if err := s.SetBudget(-1); !errors.Is(err, errNegativeBudget) {
		t.Fatalf("SetBudget(-1) err = %v", err)
	}
	// SetBudget(0)：窗口清空。
	if err := s.SetBudget(0); err != nil {
		t.Fatal(err)
	}
	if w := s.Window(); len(w) != 0 {
		t.Fatalf("after SetBudget(0): window = %+v", w)
	}

	// Sweep 验收：605800 秒时姓名删除（差值恰好 604800），城市与过敏保留。
	s.Sweep(time.Unix(605800, 0))
	if _, ok := findFact(s.Facts("用户"), "姓名"); ok {
		t.Fatal("name should be swept at 605800")
	}
	if _, ok := findFact(s.Facts("用户"), "城市"); !ok {
		t.Fatal("city should remain at 605800")
	}
	if _, ok := findFact(s.Facts("用户"), "过敏"); !ok {
		t.Fatal("pinned allergy should remain at 605800")
	}
	// 606860 秒时城市删除（2060 + 604800），固定的过敏保留。
	s.Sweep(time.Unix(606860, 0))
	if _, ok := findFact(s.Facts("用户"), "城市"); ok {
		t.Fatal("city should be swept at 606860")
	}
	if a, ok := findFact(s.Facts("用户"), "过敏"); !ok || !a.Pinned {
		t.Fatalf("pinned allergy should remain, got %+v ok=%v", a, ok)
	}
}

// ---------- 预算 100 整体缩到 30，配合两次 Flush ----------

func TestBudget100ShrinkAndFlush(t *testing.T) {
	stub := newStub()
	errBoom := errors.New("boom")
	stub.scripts[1] = []callScript{
		{err: errBoom},
		{err: errBoom},
		{facts: []Fact{uFact("姓名", "李明", false, false), uFact("城市", "上海", false, false)}},
	}
	stub.scripts[3] = []callScript{{facts: []Fact{
		uFact("城市", "北京", false, false), uFact("过敏", "花生", true, false),
	}}}
	stub.scripts[4] = []callScript{{facts: []Fact{uFact("城市", "北京", false, false)}}}

	s, err := New(stub, 100)
	if err != nil {
		t.Fatal(err)
	}
	addAcceptanceTurns(t, s, 1, 6)
	if w := s.Window(); len(w) != 6 {
		t.Fatalf("window under budget 100 = %d turns", len(w))
	}
	if len(s.Facts("用户")) != 0 {
		t.Fatal("nothing should be extracted before eviction")
	}

	if err := s.SetBudget(30); err != nil {
		t.Fatal(err)
	}
	if w := s.Window(); len(w) != 2 || w[0].Seq != 5 || w[1].Seq != 6 {
		t.Fatalf("window after shrink = %+v", w)
	}
	// 同一调用里第一到第四轮依次提取：第一轮入队，第三、第四轮生效。
	city, ok := findFact(s.Facts("用户"), "城市")
	if !ok || city.Value != "北京" || city.SourceSeq != 4 || city.ConfirmCount != 2 ||
		!city.LastConfirmed.Equal(time.Unix(2060, 0)) {
		t.Fatalf("city after shrink = %+v ok=%v", city, ok)
	}
	allergy, ok := findFact(s.Facts("用户"), "过敏")
	if !ok || !allergy.Pinned || allergy.Value != "花生" {
		t.Fatalf("allergy after shrink = %+v ok=%v", allergy, ok)
	}
	if _, ok := findFact(s.Facts("用户"), "姓名"); ok {
		t.Fatal("name must not appear before turn 1 succeeds")
	}

	// 第一次 Flush：第一轮第二次报错。
	s.Flush()
	if stub.callCount(1) != 2 {
		t.Fatalf("turn 1 calls = %d, want 2", stub.callCount(1))
	}
	if _, ok := findFact(s.Facts("用户"), "姓名"); ok {
		t.Fatal("name still must not appear after first flush")
	}
	// 第二次 Flush：第一轮成功，姓名写入，城市上海被来源序号 4 作废。
	s.Flush()
	if stub.callCount(1) != 3 {
		t.Fatalf("turn 1 calls = %d, want 3", stub.callCount(1))
	}
	name, ok := findFact(s.Facts("用户"), "姓名")
	if !ok || name.Value != "李明" || name.SourceSeq != 1 {
		t.Fatalf("name = %+v ok=%v", name, ok)
	}
	city, _ = findFact(s.Facts("用户"), "城市")
	if city.Value != "北京" || city.ConfirmCount != 2 || city.SourceSeq != 4 ||
		!city.LastConfirmed.Equal(time.Unix(2060, 0)) {
		t.Fatalf("city final = %+v", city)
	}
}

// 第一轮最后带回的城市若是北京：来源序号 1 小于已有 4，作废，计数与时间不变。
func TestLateSameValueStillDiscardedBySeq(t *testing.T) {
	stub := newStub()
	errBoom := errors.New("boom")
	stub.scripts[1] = []callScript{
		{err: errBoom},
		{err: errBoom},
		{facts: []Fact{uFact("城市", "北京", false, false)}},
	}
	stub.scripts[3] = []callScript{{facts: []Fact{uFact("城市", "北京", false, false)}}}
	stub.scripts[4] = []callScript{{facts: []Fact{uFact("城市", "北京", false, false)}}}

	s, _ := New(stub, 100)
	addAcceptanceTurns(t, s, 1, 6)
	if err := s.SetBudget(30); err != nil {
		t.Fatal(err)
	}
	s.Flush()
	s.Flush()
	city, ok := findFact(s.Facts("用户"), "城市")
	if !ok {
		t.Fatal("city missing")
	}
	if city.ConfirmCount != 2 || city.SourceSeq != 4 ||
		!city.LastConfirmed.Equal(time.Unix(2060, 0)) {
		t.Fatalf("late fact must be discarded: %+v", city)
	}
}

// ---------- 空白属性使整轮不生效 ----------

func TestBlankAttributeRejectsWholeTurn(t *testing.T) {
	stub := newStub()
	stub.scripts[1] = []callScript{{facts: []Fact{
		uFact("城市", "北京", false, false),
		{Subject: "用户", Attribute: "   ", Value: "x"},
	}}}
	s, _ := New(stub, 1)
	if _, err := s.Add(acceptanceTexts[0], time.Unix(1000, 0)); err != nil {
		t.Fatal(err)
	}
	if got := s.Facts("用户"); len(got) != 0 {
		t.Fatalf("whole turn must not take effect, got %+v", got)
	}
	if len(s.Dead()) != 0 {
		t.Fatal("first failure must not be dead yet")
	}
	s.Flush() // 第二次失败
	s.Flush() // 第三次失败 -> 死信
	if dead := s.Dead(); len(dead) != 1 || dead[0].Seq != 1 {
		t.Fatalf("dead letter = %+v", dead)
	}
	if got := s.Facts("用户"); len(got) != 0 {
		t.Fatalf("dead turn facts must never appear, got %+v", got)
	}
	s.Flush()
	if len(s.Dead()) != 1 {
		t.Fatal("dead letter list only grows")
	}
}

// ---------- 历史与墓碑的长场景（预算 1，加入即挤出即提取） ----------

func TestHistoryReplacementsAndTombstone(t *testing.T) {
	stub := newStub()
	cities := []string{"上海", "北京", "广州", "深圳", "杭州", "成都"}
	for seq, v := range cities {
		stub.scripts[int64(seq)+1] = []callScript{{facts: []Fact{uFact("城市", v, false, false)}}}
	}
	// 第七轮撤回；第八轮重写上海；第九轮前两次报错、第三次成功带西安。
	errBoom := errors.New("boom")
	stub.scripts[7] = []callScript{{facts: []Fact{uFact("城市", "", false, true)}}}
	stub.scripts[8] = []callScript{{facts: []Fact{uFact("城市", "上海", false, false)}}}
	stub.scripts[9] = []callScript{
		{err: errBoom},
		{err: errBoom},
		{facts: []Fact{uFact("城市", "西安", false, false)}},
	}
	stub.scripts[10] = []callScript{{facts: []Fact{uFact("城市", "重庆", false, false)}}}

	s, _ := New(stub, 1)
	for seq := 1; seq <= 8; seq++ {
		if _, err := s.Add(acceptanceTexts[0], time.Unix(int64(1000+seq*100), 0)); err != nil {
			t.Fatal(err)
		}
	}

	city, ok := findFact(s.Facts("用户"), "城市")
	if !ok || city.Value != "上海" || city.SourceSeq != 8 {
		t.Fatalf("after turn 8 city = %+v ok=%v", city, ok)
	}
	if h := s.History("用户", "城市"); len(h) != 0 {
		t.Fatalf("history after rewrite must be empty, got %v", h)
	}
	if _, ok := s.Tombstone("用户", "城市"); ok {
		t.Fatal("tombstone must be invalidated once the key is rewritten")
	}
	// 回看第六轮结束时的历史要求：杭州、深圳、广州。用独立存储核对；
	// 新替身重新计数，避免与前半段共享调用次数。
	stub2 := newStub()
	for seq, v := range cities {
		stub2.scripts[int64(seq)+1] = []callScript{{facts: []Fact{uFact("城市", v, false, false)}}}
	}
	s2, _ := New(stub2, 1)
	for seq := 1; seq <= 6; seq++ {
		if _, err := s2.Add(acceptanceTexts[0], time.Unix(int64(1000+seq*100), 0)); err != nil {
			t.Fatal(err)
		}
	}
	c6, _ := findFact(s2.Facts("用户"), "城市")
	if c6.Value != "成都" {
		t.Fatalf("city after 6 = %s", c6.Value)
	}
	if h := s2.History("用户", "城市"); len(h) != 3 || h[0] != "杭州" || h[1] != "深圳" || h[2] != "广州" {
		t.Fatalf("history after 6 = %v", h)
	}
	tbSeq, tbOK := s2.Tombstone("用户", "城市")
	if tbOK {
		t.Fatalf("no tombstone expected before withdrawal, got seq %d", tbSeq)
	}
	// 第七轮撤回后的墓碑。
	if seq, ok := s.Tombstone("用户", "城市"); ok {
		t.Fatalf("tombstone must be invalidated by turn 8, got seq %d", seq)
	}

	// 第九轮加入即报错入队；第十轮加入时先重试第九轮（再错），再写入重庆。
	if _, err := s.Add(acceptanceTexts[0], time.Unix(2000, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(acceptanceTexts[0], time.Unix(2100, 0)); err != nil {
		t.Fatal(err)
	}
	city, _ = findFact(s.Facts("用户"), "城市")
	if city.Value != "重庆" || city.SourceSeq != 10 {
		t.Fatalf("city after turn 10 = %+v", city)
	}
	if h := s.History("用户", "城市"); len(h) != 1 || h[0] != "上海" {
		t.Fatalf("history after turn 10 = %v", h)
	}
	if stub.callCount(9) != 2 {
		t.Fatalf("turn 9 calls = %d, want 2", stub.callCount(9))
	}

	// Flush 让第九轮第三次成功：西安来源序号 9 小于 10，作废。
	s.Flush()
	city, _ = findFact(s.Facts("用户"), "城市")
	if city.Value != "重庆" || city.SourceSeq != 10 {
		t.Fatalf("late 西安 must be discarded, city = %+v", city)
	}
	if h := s.History("用户", "城市"); len(h) != 1 || h[0] != "上海" {
		t.Fatalf("history unchanged = %v", h)
	}
}

// 顺序执行时，待提取队列先于新挤出轮次重试：序号 3 的轮次在第五轮之前
// 已成功，随后被序号 5 的撤回删除。终态与“被墓碑挡住”一致：城市不存在、
// 墓碑序号 5。
func TestTombstoneSequentialEndState(t *testing.T) {
	stub := newStub()
	errBoom := errors.New("boom")
	stub.scripts[1] = []callScript{{facts: []Fact{uFact("城市", "上海", false, false)}}}
	stub.scripts[2] = []callScript{{facts: []Fact{uFact("城市", "北京", false, false)}}}
	stub.scripts[3] = []callScript{
		{err: errBoom},
		{err: errBoom},
		{facts: []Fact{uFact("城市", "广州", false, false)}},
	}
	stub.scripts[5] = []callScript{{facts: []Fact{uFact("城市", "", false, true)}}}

	s, _ := New(stub, 1)
	for seq := 1; seq <= 5; seq++ {
		if _, err := s.Add(acceptanceTexts[0], time.Unix(int64(seq*100), 0)); err != nil {
			t.Fatal(err)
		}
	}
	if got := s.Facts("用户"); len(got) != 0 {
		t.Fatalf("city must not exist after withdrawal, got %+v", got)
	}
	if seq, ok := s.Tombstone("用户", "城市"); !ok || seq != 5 {
		t.Fatalf("tombstone = seq %d ok %v", seq, ok)
	}
	if stub.callCount(3) != 3 {
		t.Fatalf("turn 3 calls = %d, want 3", stub.callCount(3))
	}
}

// 复现题面的精确场景：序号 3 的轮次前两次报错，第三次提取在另一个
// goroutine 里被卡住（running）；第五轮加入时重试跳过 running 的轮次，
// 先执行序号 5 的撤回并写下墓碑。放行后序号 3 提取成功，但被序号 5 的
// 墓碑挡住，城市不会重新出现。
func TestTombstoneBlocksLateExtraction(t *testing.T) {
	stub := newStub()
	errBoom := errors.New("boom")
	stub.scripts[1] = []callScript{{facts: []Fact{uFact("城市", "上海", false, false)}}}
	stub.scripts[2] = []callScript{{facts: []Fact{uFact("城市", "北京", false, false)}}}
	stub.scripts[3] = []callScript{
		{err: errBoom},
		{err: errBoom},
		{facts: []Fact{uFact("城市", "广州", false, false)}},
	}
	stub.scripts[5] = []callScript{{facts: []Fact{uFact("城市", "", false, true)}}}

	// 第三次调用序号 3 时阻塞。
	release := make(chan struct{})
	stub.release[3] = release
	stub.blockAfter[3] = 3
	stub.entered[3] = make(chan struct{})

	s, _ := New(stub, 1)
	// 前四轮：第三轮两次报错后留在队列。
	for seq := 1; seq <= 4; seq++ {
		if _, err := s.Add(acceptanceTexts[0], time.Unix(int64(seq*100), 0)); err != nil {
			t.Fatal(err)
		}
	}
	if stub.callCount(3) != 2 {
		t.Fatalf("turn 3 calls before block = %d, want 2", stub.callCount(3))
	}

	// 另起一个调用重试第三轮，它会卡在 Extractor 里并保持 running。
	flushDone := make(chan struct{})
	go func() {
		s.Flush()
		close(flushDone)
	}()
	select {
	case <-stub.entered[3]:
	case <-time.After(2 * time.Second):
		t.Fatal("turn 3 extraction never entered blocking call")
	}

	// 第五轮加入：running 的第三轮被跳过，第五轮撤回先生效。
	if _, err := s.Add(acceptanceTexts[0], time.Unix(500, 0)); err != nil {
		t.Fatal(err)
	}
	if seq, ok := s.Tombstone("用户", "城市"); !ok || seq != 5 {
		t.Fatalf("tombstone should be seq 5, got seq %d ok %v", seq, ok)
	}
	if got := s.Facts("用户"); len(got) != 0 {
		t.Fatalf("city withdrawn, got %+v", got)
	}

	// 放行：第三轮提取成功，但事实被墓碑挡下。
	close(release)
	select {
	case <-flushDone:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Flush never completed")
	}
	if got := s.Facts("用户"); len(got) != 0 {
		t.Fatalf("late fact must be blocked by tombstone, got %+v", got)
	}
	if seq, ok := s.Tombstone("用户", "城市"); !ok || seq != 5 {
		t.Fatalf("tombstone remains seq 5, got seq %d ok %v", seq, ok)
	}
}

// ---------- 固定标记与 Sweep ----------

func TestPinnedReplacementAndSweep(t *testing.T) {
	stub := newStub()
	stub.scripts[1] = []callScript{{facts: []Fact{uFact("过敏", "花生", true, false)}}}
	stub.scripts[2] = []callScript{{facts: []Fact{uFact("过敏", "无", false, false)}}}
	// 第三轮首次成功；第四轮首次提取报错、下一次 Flush 重试成功，
	// 同值“素食”因此确认两次，固定标记保留。
	stub.scripts[3] = []callScript{{facts: []Fact{uFact("饮食", "素食", true, false)}}}
	stub.scripts[4] = []callScript{
		{err: errors.New("boom")},
		{facts: []Fact{uFact("饮食", "素食", false, false)}},
	}

	s, _ := New(stub, 1)
	s.Add("a", time.Unix(1000, 0))
	s.Add("a", time.Unix(2000, 0))
	s.Add("a", time.Unix(3000, 0))
	s.Add("a", time.Unix(3060, 0)) // 第四轮入队；本次调用先完成第三轮
	s.Add("a", time.Unix(3100, 0)) // 触发第四轮第一次提取（报错），第五轮入队
	if got := stub.callCount(4); got != 1 {
		t.Fatalf("turn 4 calls after turn 5 = %d, want 1", got)
	}
	s.Flush() // 第四轮重试成功（素食确认第二次），随后第五轮无事实
	if got := stub.callCount(4); got != 2 {
		t.Fatalf("turn 4 extraction calls = %d, want 2", got)
	}

	allergy, _ := findFact(s.Facts("用户"), "过敏")
	if allergy.Value != "无" || allergy.Pinned {
		t.Fatalf("replacement must drop pinned flag: %+v", allergy)
	}
	if h := s.History("用户", "过敏"); len(h) != 1 || h[0] != "花生" {
		t.Fatalf("allergy history = %v", h)
	}
	diet, _ := findFact(s.Facts("用户"), "饮食")
	if diet.Value != "素食" || !diet.Pinned || diet.ConfirmCount != 2 {
		t.Fatalf("same value keeps pinned OR and count 2: %+v", diet)
	}

	s.Sweep(time.Unix(606799, 0))
	if _, ok := findFact(s.Facts("用户"), "过敏"); !ok {
		t.Fatal("allergy must remain at 606799 (diff 604799)")
	}
	if _, ok := findFact(s.Facts("用户"), "饮食"); !ok {
		t.Fatal("diet must remain at 606799")
	}
	s.Sweep(time.Unix(606800, 0))
	if _, ok := findFact(s.Facts("用户"), "过敏"); ok {
		t.Fatal("allergy must be deleted at 606800 (diff exactly 604800)")
	}
	if d, ok := findFact(s.Facts("用户"), "饮食"); !ok || !d.Pinned {
		t.Fatalf("pinned diet must survive sweep: %+v ok=%v", d, ok)
	}
}

// 撤回一个本来就不存在的键也要留墓碑；随后序号更小的事实被挡住，
// 序号更大的事实可以正常写入并使墓碑失效。
func TestWithdrawMissingKeyLeavesTombstone(t *testing.T) {
	stub := newStub()
	stub.scripts[1] = []callScript{{facts: []Fact{uFact("城市", "", false, true)}}}
	stub.scripts[2] = []callScript{{facts: []Fact{uFact("城市", "北京", false, false)}}}
	stub.scripts[3] = []callScript{{facts: []Fact{uFact("城市", "上海", false, false)}}}

	s, _ := New(stub, 1)
	s.Add(acceptanceTexts[0], time.Unix(1000, 0)) // 撤回不存在的键（12 词元，加入即挤出）
	if seq, ok := s.Tombstone("用户", "城市"); !ok || seq != 1 {
		t.Fatalf("tombstone on missing key = seq %d ok %v", seq, ok)
	}
	s.Add(acceptanceTexts[0], time.Unix(2000, 0)) // 序号 2 > 墓碑 1，正常写入
	city, ok := findFact(s.Facts("用户"), "城市")
	if !ok || city.Value != "北京" || city.SourceSeq != 2 {
		t.Fatalf("city after larger-seq write = %+v ok=%v", city, ok)
	}
	if _, ok := s.Tombstone("用户", "城市"); ok {
		t.Fatal("tombstone must be invalidated by the larger-seq write")
	}
}

// 主体去空白后为空与属性为空一样，使整轮事实全部不生效并记一次失败。
func TestBlankSubjectRejectsWholeTurn(t *testing.T) {
	stub := newStub()
	stub.scripts[1] = []callScript{{facts: []Fact{
		{Subject: "   ", Attribute: "城市", Value: "北京"},
	}}}
	s, _ := New(stub, 1)
	s.Add("a", time.Unix(1000, 0))
	if got := s.Facts("用户"); len(got) != 0 {
		t.Fatalf("blank subject must reject the whole turn, got %+v", got)
	}
	if dead := s.Dead(); len(dead) != 0 {
		t.Fatalf("first failure must not enter dead letter, got %+v", dead)
	}
}

func TestNewNegativeBudget(t *testing.T) {
	if _, err := New(nil, -1); !errors.Is(err, errNegativeBudget) {
		t.Fatalf("New(-1) err = %v", err)
	}
}

// ---------- 时间戳规则 ----------

func TestTimestampOrdering(t *testing.T) {
	stub := newStub()
	s, _ := New(stub, 100)
	seq, err := s.Add("a", time.Unix(1000, 0))
	if err != nil || seq != 1 {
		t.Fatalf("first add seq=%d err=%v", seq, err)
	}
	if _, err := s.Add("b", time.Unix(999, 0)); !errors.Is(err, errTimestampOrder) {
		t.Fatalf("earlier timestamp err = %v", err)
	}
	// 被拒绝的轮次不占序号。
	seq, err = s.Add("c", time.Unix(1000, 0))
	if err != nil || seq != 2 {
		t.Fatalf("equal timestamp accepted with seq=%d err=%v", seq, err)
	}
	if w := s.Window(); len(w) != 2 {
		t.Fatalf("rejected turn must not enter window: %+v", w)
	}
}

// ---------- 单轮超预算：进窗口后立刻被挤出并提取 ----------

func TestSingleOversizedTurnEvictedImmediately(t *testing.T) {
	stub := newStub()
	stub.scripts[1] = []callScript{{facts: []Fact{uFact("城市", "上海", false, false)}}}
	s, _ := New(stub, 1)
	if _, err := s.Add(acceptanceTexts[0], time.Unix(1000, 0)); err != nil {
		t.Fatal(err)
	}
	if w := s.Window(); len(w) != 0 {
		t.Fatalf("oversized turn must leave window immediately: %+v", w)
	}
	city, ok := findFact(s.Facts("用户"), "城市")
	if !ok || city.Value != "上海" {
		t.Fatalf("immediate extraction failed: %+v", city)
	}
}

// ---------- 同轮同键后者覆盖，只算一次写入 ----------

func TestSameTurnSameKeyLastWins(t *testing.T) {
	stub := newStub()
	stub.scripts[1] = []callScript{{facts: []Fact{
		uFact("城市", "上海", false, false),
		uFact("城市", "北京", false, false),
	}}}
	s, _ := New(stub, 1)
	s.Add(acceptanceTexts[0], time.Unix(1000, 0))
	city, _ := findFact(s.Facts("用户"), "城市")
	if city.Value != "北京" || city.ConfirmCount != 1 {
		t.Fatalf("last write wins, single write: %+v", city)
	}
	if h := s.History("用户", "城市"); len(h) != 0 {
		t.Fatalf("no history within one turn: %v", h)
	}
}

func TestValueTrimmingAndSubjectKeySeparation(t *testing.T) {
	stub := newStub()
	stub.scripts[1] = []callScript{{facts: []Fact{
		uFact("城市", "  北京  ", false, false),
		{Subject: "助手", Attribute: "城市", Value: "深圳"},
	}}}
	s, _ := New(stub, 1)
	s.Add(acceptanceTexts[0], time.Unix(1000, 0))
	userCity, ok := findFact(s.Facts("用户"), "城市")
	if !ok || userCity.Value != "北京" {
		t.Fatalf("trimmed value = %+v ok=%v", userCity, ok)
	}
	assistantCity, ok := findFact(s.Facts("助手"), "城市")
	if !ok || assistantCity.Value != "深圳" {
		t.Fatalf("assistant city is a separate key: %+v ok=%v", assistantCity, ok)
	}
}

// ---------- 并发 ----------

func TestConcurrentAdds(t *testing.T) {
	stub := newStub()
	s, _ := New(stub, 100000)
	// 时间戳在 Add 外部生成时，无法同时保证“并发提交”与“时间戳随到达
	// 单调”——Go 通道唤醒等待者不保证顺序。这里串行提交 100 轮，专注
	// 验证序号从 1 连续分配、无重复且窗口不超预算；锁的并发安全性由
	// -race 与 TestExtractorBlockDoesNotBlockStore 覆盖。
	base := time.Unix(1000, 0)
	for n := int64(1); n <= 100; n++ {
		seq, err := s.Add("x", base.Add(time.Duration(n)*time.Second))
		if err != nil {
			t.Fatalf("Add %d: %v", n, err)
		}
		if seq != n {
			t.Fatalf("seq = %d, want %d", seq, n)
		}
	}

	w := s.Window()
	if len(w) != 100 {
		t.Fatalf("window turns = %d, want 100", len(w))
	}
	seen := make(map[int64]bool, 100)
	var total int
	for _, turn := range w {
		if seen[turn.Seq] {
			t.Fatalf("duplicate seq %d", turn.Seq)
		}
		seen[turn.Seq] = true
		total += turn.tokens
	}
	for seq := int64(1); seq <= 100; seq++ {
		if !seen[seq] {
			t.Fatalf("missing seq %d", seq)
		}
	}
	if total > 100000 {
		t.Fatalf("window tokens %d exceed budget", total)
	}
}

// 两个 goroutine 用相同时间戳并发 Add（相等时间戳允许），压测序号
// 分配与窗口状态的并发安全性；配合 go test -race 检查数据竞争。
func TestConcurrentAddsSameTimestamp(t *testing.T) {
	stub := newStub()
	s, _ := New(stub, 100000)
	ts := time.Unix(1000, 0)
	var wg sync.WaitGroup
	errCh := make(chan error, 100)
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if _, err := s.Add("x", ts); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent equal-timestamp Add: %v", err)
	}
	w := s.Window()
	if len(w) != 100 {
		t.Fatalf("window turns = %d, want 100", len(w))
	}
	seen := make(map[int64]bool, 100)
	for _, turn := range w {
		if seen[turn.Seq] {
			t.Fatalf("duplicate seq %d", turn.Seq)
		}
		seen[turn.Seq] = true
	}
	for seq := int64(1); seq <= 100; seq++ {
		if !seen[seq] {
			t.Fatalf("missing seq %d", seq)
		}
	}
}

func TestExtractorBlockDoesNotBlockStore(t *testing.T) {
	stub := newStub()
	release := make(chan struct{})
	stub.release[1] = release
	stub.blockAfter[1] = 1
	stub.entered[1] = make(chan struct{})
	stub.scripts[1] = []callScript{{facts: []Fact{uFact("城市", "上海", false, false)}}}

	s, _ := New(stub, 1) // 第一轮加入即挤出，提取会卡住
	done := make(chan struct{})
	go func() {
		_, _ = s.Add(acceptanceTexts[0], time.Unix(1000, 0))
		close(done)
	}()

	select {
	case <-stub.entered[1]:
	case <-time.After(2 * time.Second):
		t.Fatal("extractor never entered")
	}

	// 提取器卡住期间，另一个 goroutine 的 Add 与 Window 仍要能返回。
	otherDone := make(chan error, 1)
	go func() {
		_, err := s.Add(acceptanceTexts[1], time.Unix(1060, 0))
		otherDone <- err
	}()
	select {
	case err := <-otherDone:
		if err != nil {
			t.Fatalf("Add during blocked extraction: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Add blocked while extractor is stuck")
	}
	// 第二轮同样单轮超预算，加入即被挤出；它的提取在第一轮的扫描里被
	// running 标记跳过，因此窗口为空、队列保留两轮，卡住的轮次不丢失。
	if w := s.Window(); len(w) != 0 {
		t.Fatalf("window during blocked extraction = %+v", w)
	}

	// 放行后卡住的轮次照常提取，第二轮随后也完成。
	close(release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Add never completed")
	}
	s.Flush()
	city, ok := findFact(s.Facts("用户"), "城市")
	if !ok || city.Value != "上海" || city.SourceSeq != 1 {
		t.Fatalf("blocked turn lost: %+v ok=%v", city, ok)
	}
}
