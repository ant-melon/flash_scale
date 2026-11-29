-- KEYS[1] 媒体侧体验频控 key（media:freq:{uid}:{slot}）
-- ARGV[1] 窗口秒数, ARGV[2] 窗口内最大展示次数
-- 返回: 1 允许, 0 超出频控
local key = KEYS[1]
local ttl = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local n = tonumber(redis.call('GET', key) or '0')
if n >= limit then
  return 0
end
redis.call('INCR', key)
if ttl > 0 then
  redis.call('EXPIRE', key, ttl)
end
return 1
