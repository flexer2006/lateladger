if #KEYS < 1 or not KEYS[1] or KEYS[1] == '' or #ARGV < 8 then
    return 0
end

local nonce = ARGV[1]
local fingerprint = ARGV[2]
local event_id = ARGV[3]
local remaining = ARGV[4]
local epoch = ARGV[5]
local degraded = ARGV[6]
local wal_persisted = ARGV[7]
local ttl_ms = tonumber(ARGV[8])

if not fingerprint or fingerprint == '' or not event_id or event_id == '' or not ttl_ms or ttl_ms <= 0 or ttl_ms ~= math.floor(ttl_ms) then
    return 0
end

if redis.call('EXISTS', KEYS[1]) == 1 then
    local cur_state = redis.call('HGET', KEYS[1], 'state') or ''
    local cur_fp = redis.call('HGET', KEYS[1], 'fingerprint') or ''
    local cur_nonce = redis.call('HGET', KEYS[1], 'nonce') or ''
    if cur_fp ~= '' and cur_fp ~= fingerprint then
        return 0
    end
    if cur_state == 'FINALIZED' then
        return 1
    end
    if nonce ~= '' and cur_nonce ~= '' and cur_nonce ~= nonce then
        return 0
    end
end

redis.call('HSET', KEYS[1],
    'state', 'FINALIZED',
    'fingerprint', fingerprint,
    'nonce', nonce,
    'event_id', event_id,
    'remaining', remaining,
    'epoch', epoch,
    'degraded', degraded,
    'wal_persisted', wal_persisted
)
redis.call('PEXPIRE', KEYS[1], ttl_ms)
return 1
