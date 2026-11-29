-- KEYS[1] 预算 key（ad:budget:{adID}），值为剩余预算（单位：分）
-- ARGV[1] 本次扣减金额（分）
-- 返回: >=0 扣减后余额, -1 预算不足
local key = KEYS[1]
local cost = tonumber(ARGV[1])
local remain = tonumber(redis.call('GET', key) or '0')
if remain < cost then
  return -1
end
redis.call('DECRBY', key, cost)
return remain - cost
