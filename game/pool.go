// Package game 定义游戏抽奖的领域模型与奖品池。
package game

import "fmt"

// PrizeConfig 是奖池中的一个奖品配置。Stock=-1 表示无限库存。
// 注意 proto 生成的 Prize 是对外响应消息，这里用 PrizeConfig 避免重名。
type PrizeConfig struct {
	ID     string
	Name   string
	Rarity string // common / rare / epic / legendary
	Weight int    // 相对权重，非百分比
	Stock  int64
}

// Pool 是一个奖池。
type Pool struct {
	ID        string
	Prizes    []PrizeConfig
	Threshold int64 // 连续未出 epic/legendary 达到该值触发保底
}

var pools = map[string]Pool{
	"newbie-carnival": {
		ID: "newbie-carnival",
		Prizes: []PrizeConfig{
			{ID: "gold-100", Name: "金币×100", Rarity: "common", Weight: 600, Stock: -1},
			{ID: "potion", Name: "体力药水", Rarity: "common", Weight: 300, Stock: 500},
			{ID: "skin-blue", Name: "蓝色时装", Rarity: "rare", Weight: 80, Stock: 100},
			{ID: "hero-fragment", Name: "英雄碎片", Rarity: "epic", Weight: 18, Stock: 30},
			{ID: "legendary-sword", Name: "传说之剑", Rarity: "legendary", Weight: 2, Stock: 5},
		},
		Threshold: 10,
	},
}

// GetPool 按 ID 取奖池配置。
func GetPool(id string) (Pool, error) {
	p, ok := pools[id]
	if !ok {
		return Pool{}, fmt.Errorf("unknown pool %q", id)
	}
	return p, nil
}

// IsRare 判断是否高稀有（保底判定用）。
func IsRare(rarity string) bool {
	return rarity == "epic" || rarity == "legendary"
}
