package memorystore

import "unicode"

// CountTokens 按约定统计文本的词元数：
//   - 每个非 ASCII 字符记 1 个（汉字及其他非 ASCII 字符一视同仁）；
//   - 连续的 ASCII 字母数字作为一段，每满 4 个记 1 个，尾部不足 4 个也记 1 个；
//   - 其余非空白字符（ASCII 标点等）各记 1 个；
//   - 空白字符（ASCII 与非 ASCII 空白）不记。
func CountTokens(text string) int {
	total := 0
	alnum := 0
	flushAlnum := func() {
		if alnum > 0 {
			total += (alnum + 3) / 4 // ceil(alnum/4)
			alnum = 0
		}
	}
	for _, r := range text {
		switch {
		case r > unicode.MaxASCII:
			flushAlnum()
			if unicode.IsSpace(r) {
				continue
			}
			total++
		case isASCIIAlnum(r):
			alnum++
		default:
			flushAlnum()
			if unicode.IsSpace(r) {
				continue
			}
			total++
		}
	}
	flushAlnum()
	return total
}

func isASCIIAlnum(r rune) bool {
	return (r >= 'a' && r <= 'z') ||
		(r >= 'A' && r <= 'Z') ||
		r >= '0' && r <= '9'
}
