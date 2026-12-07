package logic

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// newDrawID 生成一个确定性的开箱批次 ID：同一 seed + 奖池 + 用户得到相同 ID，
// 便于消息重投时幂等落库（draw_id 作为数据库唯一键）。
func newDrawID(seed int64, poolID, userID string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d|%s|%s", seed, poolID, userID)))
	return "draw-" + hex.EncodeToString(sum[:16])
}
