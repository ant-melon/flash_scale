-- 补偿回滚：撤销一次成功扣减（仅当订单消息最终发送失败时调用）
-- KEYS[1] 库存 key, KEYS[2] 已购用户 set key
-- ARGV[1] 用户 ID, ARGV[2] 购买数量
-- 返回: 1 已回滚（用户确实在集合中）, 0 用户不在集合（无需回滚）
-- 用 SISMEMBER 做闸门：只回滚「确实扣过库存」的请求，避免重复回滚导致库存虚增。
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 0 then
  return 0
end
redis.call('SREM', KEYS[2], ARGV[1])
redis.call('INCRBY', KEYS[1], ARGV[2])
return 1
