
redis.call('HSETNX', KEYS[1], 'planned', ARGV[10])
return {'OK', redis.call('HGET', KEYS[1], 'planned')}
