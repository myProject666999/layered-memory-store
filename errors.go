package memorystore

import "errors"

var (
	// errNegativeBudget 在初始预算或 SetBudget 收到负数时返回。
	errNegativeBudget = errors.New("memorystore: budget must not be negative")
	// errTimestampOrder 在新轮次时间戳早于上一轮时间戳时返回。
	errTimestampOrder = errors.New("memorystore: turn timestamp is earlier than previous turn")
)
