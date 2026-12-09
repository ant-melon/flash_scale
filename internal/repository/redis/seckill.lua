-- KEYS[1] 库存 key, KEYS[2] 已购用户 set key
-- ARGV[1] 用户 ID, ARGV[2] 购买数量
-- 返回: >=0 剩余库存, -1 库存不足, -2 重复抢购
local stock = tonumber(redis.call('GET', KEYS[1]) or '0')
local want = tonumber(ARGV[2])
-- 库存不足
if stock < want then
  return -1
end
-- 防止重复抢购
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then
  return -2
end
-- 扣减库存
redis.call('SADD', KEYS[2], ARGV[1])
redis.call('DECRBY', KEYS[1], want)
-- 返回剩余库存
return stock - want
