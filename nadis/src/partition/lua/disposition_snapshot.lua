
return {
    redis.call('HGET', KEYS[1], 'state'),
    redis.call('HGET', KEYS[1], 'park_id'),
    redis.call('HGET', KEYS[1], 'transition_operation_id'),
    redis.call('GET', KEYS[2])
}
