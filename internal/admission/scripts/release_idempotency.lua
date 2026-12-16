if #KEYS < 1 or not KEYS[1] or KEYS[1] == '' or #ARGV < 1 then
    return 0
end

local nonce = ARGV[1]
if not nonce or nonce == '' then
    return 0
end

if redis.call('EXISTS', KEYS[1]) == 0 then
    return 1
end

local state = redis.call('HGET', KEYS[1], 'state')
local cur_nonce = redis.call('HGET', KEYS[1], 'nonce')
if state == 'IN_PROGRESS' and cur_nonce == nonce then
    redis.call('DEL', KEYS[1])
    return 1
end

return 0
