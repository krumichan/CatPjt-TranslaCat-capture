package httpapi

import (
	"errors"
	"strconv"

	"github.com/gin-gonic/gin"
)

// Replica は認証済み所有者を割り当てる固定スロット。ゼロ値は単独運転を表す。
type Replica struct {
	count int64
	slot  int64
}

// ParseReplica は固定台数とゼロ始まりの担当番号を対で検証する。省略時は単独運転とする。
func ParseReplica(count, slot string) (Replica, error) {
	if count == "" && slot == "" {
		return Replica{}, nil
	}

	// 不正な分割数では起動させず、全台が同じ所有者を受け付ける事故を防ぐ。
	n, countErr := strconv.ParseInt(count, 10, 32)
	i, slotErr := strconv.ParseInt(slot, 10, 32)
	if countErr != nil || slotErr != nil || n < 1 || i < 0 || i >= n {
		return Replica{}, errors.New("require CAPTURE_REPLICA_COUNT > CAPTURE_REPLICA_SLOT >= 0")
	}
	return Replica{count: n, slot: i}, nil
}

// requireReplica は認証済みの所有者で受付・再送・照会・取消の担当を固定する。
// 誤配送時は本文や作業に触れず、ゲートウェイへ正しい番号と 503 を返す。
func (r Replica) requireReplica(c *gin.Context) {
	if r.count > 1 {
		target := c.GetInt64("owner") % r.count
		if target != r.slot {
			c.Header("X-TranslaCat-OCR-Slot", strconv.FormatInt(target, 10))
			c.Abort()
			fail(c, unavailable)
			return
		}
	}
	c.Next()
}
