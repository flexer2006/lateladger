if #KEYS < 1 or not KEYS[1] or KEYS[1] == '' or #ARGV < 3 then
    return {'-1', '', '', '', '', '0', '0', '0', '0'}
end

local fingerprint = ARGV[1]
local nonce = ARGV[2]
local ttl_ms = tonumber(ARGV[3])
if not fingerprint or fingerprint == '' or not nonce or nonce == '' or not ttl_ms or ttl_ms <= 0 or ttl_ms ~= math.floor(ttl_ms) then
    return {'-1', '', '', '', '', '0', '0', '0', '0'}
end

if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('HSET', KEYS[1],
        'state', 'IN_PROGRESS',
        'fingerprint', fingerprint,
        'nonce', nonce,
        'event_id', '',
        'remaining', '0',
        'epoch', '0',
        'degraded', '0',
        'wal_persisted', '0'
    )
    redis.call('PEXPIRE', KEYS[1], ttl_ms)
    return {'1', 'IN_PROGRESS', fingerprint, nonce, '', '0', '0', '0', '0'}
end

local state = redis.call('HGET', KEYS[1], 'state') or ''
local stored_fp = redis.call('HGET', KEYS[1], 'fingerprint') or ''
local stored_nonce = redis.call('HGET', KEYS[1], 'nonce') or ''
local event_id = redis.call('HGET', KEYS[1], 'event_id') or ''
local remaining = redis.call('HGET', KEYS[1], 'remaining') or '0'
local epoch = redis.call('HGET', KEYS[1], 'epoch') or '0'
local degraded = redis.call('HGET', KEYS[1], 'degraded') or '0'
local wal_persisted = redis.call('HGET', KEYS[1], 'wal_persisted') or '0'

if stored_fp ~= '' and stored_fp ~= fingerprint then
    return {'4', state, stored_fp, stored_nonce, event_id, remaining, epoch, degraded, wal_persisted}
end

if state == 'FINALIZED' then
    return {'3', 'FINALIZED', stored_fp, stored_nonce, event_id, remaining, epoch, degraded, wal_persisted}
end

return {'2', 'IN_PROGRESS', stored_fp, stored_nonce, '', '0', '0', '0', '0'}
