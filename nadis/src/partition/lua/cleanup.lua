
local ids = redis.call('HGET', KEYS[1], 'new_ids') or ''
redis.call('DEL', KEYS[4], KEYS[5])
redis.call('EXPIRE', KEYS[1], 86400)
return {'OK', ids}
