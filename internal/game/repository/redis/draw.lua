-- KEYS[1] 保底计数 key（game:pity:{pool}:{user}）
-- KEYS[2] 奖池库存 hash key（game:stock:{pool}），field=prize_id, value=剩余库存
-- ARGV[1] 抽取次数 count
-- ARGV[2] 保底阈值 threshold（连续未出 epic/legendary 达到该值则必出）
-- ARGV[3] 奖品数量 n
-- ARGV[4] 随机种子 seed（Go 侧 crypto/rand 生成，落库后可重放审计）
-- ARGV[5..] 每个奖品 4 参数：prize_id, rarity, weight, stock(-1=无限)
--
-- 返回扁平数组：
--   {-2}                                  参数错误
--   {-1}                                  库存不足（流拍）
--   {0, pity_after, pid, rarity, flag, ...}  成功；flag=1 表示本次触发保底
--
-- 设计要点：概率判定 + 保底 + 扣库存全部在 Redis 单线程内原子完成，杜绝
-- 「先判定后扣库存」之间被插队导致的超发。随机源由外部种子驱动，
-- 相同种子 + 相同库存快照可完整重放，满足游戏抽奖的可审计要求。

local count = tonumber(ARGV[1])
local threshold = tonumber(ARGV[2])
local n = tonumber(ARGV[3])
local seed = tonumber(ARGV[4]) or 1
if not count or count < 1 or count > 100 or not n or n < 1 then
  return {-2}
end

-- 确定性伪随机（LCG），种子来自外部，结果可重放
local function next_rand()
  seed = (seed * 1103515245 + 12345) % 2147483648
  return seed
end

-- 解析奖品配置
local prizes = {}
local idx = 5
for i = 1, n do
  local pid = ARGV[idx]
  local rarity = ARGV[idx + 1]
  local weight = tonumber(ARGV[idx + 2])
  local stock = tonumber(ARGV[idx + 3])
  idx = idx + 4
  table.insert(prizes, { id = pid, rarity = rarity, weight = weight, stock = stock })
end

local pity = tonumber(redis.call('GET', KEYS[1]) or '0')
local results = {}

for draw = 1, count do
  -- 保底：距上次高稀有已累计 threshold-1 次未出，本次强制高稀有
  local force_rare = (pity + 1) >= threshold

  -- 构造候选池：过滤库存为 0 的奖品；保底时只留 epic/legendary
  local pool = {}
  local total = 0
  for _, p in ipairs(prizes) do
    local remain = p.stock
    if remain ~= -1 then
      remain = tonumber(redis.call('HGET', KEYS[2], p.id) or '0')
    end
    if remain > 0 or remain == -1 then
      local is_rare = (p.rarity == 'epic' or p.rarity == 'legendary')
      if (not force_rare) or is_rare then
        table.insert(pool, { prize = p, weight = p.weight })
        total = total + p.weight
      end
    end
  end

  if total <= 0 then
    return {-1}
  end

  -- 加权随机：基于外部种子的确定性序列
  local roll = next_rand() % total
  local acc = 0
  local won = nil
  for _, item in ipairs(pool) do
    acc = acc + item.weight
    if roll < acc then
      won = item.prize
      break
    end
  end

  -- 扣库存（无限库存 -1 不扣）；HINCRBY 后为负说明并发超发，回补并流拍
  if won.stock ~= -1 then
    local left = redis.call('HINCRBY', KEYS[2], won.id, -1)
    if left < 0 then
      redis.call('HINCRBY', KEYS[2], won.id, 1)
      return {-1}
    end
  end

  -- 更新保底计数：出高稀有清零，否则累加
  if won.rarity == 'epic' or won.rarity == 'legendary' then
    redis.call('SET', KEYS[1], 0)
    pity = 0
  else
    pity = pity + 1
    redis.call('SET', KEYS[1], pity)
  end

  table.insert(results, won.id)
  table.insert(results, won.rarity)
  table.insert(results, force_rare and 1 or 0)
end

return {0, pity, unpack(results)}
