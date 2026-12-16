local MAX_SAFE_INT = 9007199254740991
local MIN_SAFE_INT = -9007199254740991

local function parse_safe_int(raw)
    if raw == nil or raw == false or raw == '' then
        return nil
    end
    local n = tonumber(raw)
    if not n or n ~= n or n ~= math.floor(n) then
        return nil
    end
    if n >= MAX_SAFE_INT or n <= MIN_SAFE_INT then
        return nil
    end
    return n
end

if #KEYS < 1 or not KEYS[1] or KEYS[1] == '' or #ARGV < 4 then
    return 0
end

local balance = parse_safe_int(ARGV[1])
local overage_limit = parse_safe_int(ARGV[2])
local allow_overage = parse_safe_int(ARGV[3])
local new_epoch = parse_safe_int(ARGV[4])

if not balance or not overage_limit or overage_limit > 0 then
    return 0
end
if allow_overage ~= 0 and allow_overage ~= 1 then
    return 0
end
if not new_epoch or new_epoch < 0 then
    return 0
end

local ttl = nil
if ARGV[5] ~= nil and ARGV[5] ~= '' then
    ttl = parse_safe_int(ARGV[5])
    if not ttl or ttl <= 0 then
        return 0
    end
end

local key_exists = redis.call('EXISTS', KEYS[1])
local existing_epoch = -1
if key_exists == 1 then
    local raw_existing_epoch = redis.call('HGET', KEYS[1], 'epoch')
    local parsed_existing = parse_safe_int(raw_existing_epoch)
    if parsed_existing and parsed_existing >= 0 then
        existing_epoch = parsed_existing
    end
end

if key_exists == 0 or new_epoch > existing_epoch then
    redis.call('HSET', KEYS[1],
        'balance', string.format("%.0f", balance),
        'overage_limit', string.format("%.0f", overage_limit),
        'allow_overage', string.format("%.0f", allow_overage),
        'epoch', string.format("%.0f", new_epoch)
    )
    if ttl then
        redis.call('EXPIRE', KEYS[1], ttl)
    end
    return 1
elseif new_epoch == existing_epoch then
    return 1
end

return 0
