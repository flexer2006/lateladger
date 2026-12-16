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
    return {-2, 0, 0}
end

local exists = redis.call('EXISTS', KEYS[1])
if exists == 0 then
    return {-1, 0, 0}
end

local raw_epoch = redis.call('HGET', KEYS[1], 'epoch')
local active_epoch = parse_safe_int(raw_epoch)
if not active_epoch or active_epoch < 0 then
    return {-1, 0, 0}
end

local expected_epoch = parse_safe_int(ARGV[4])
if not expected_epoch or expected_epoch < 0 or active_epoch ~= expected_epoch then
    return {-1, 0, active_epoch}
end

local requested = parse_safe_int(ARGV[1])
if not requested or requested <= 0 then
    return {-2, 0, active_epoch}
end

local raw_balance = redis.call('HGET', KEYS[1], 'balance')
local balance = parse_safe_int(raw_balance)
if not balance then
    return {-1, 0, active_epoch}
end

local allow_overage = nil
if ARGV[2] ~= nil and ARGV[2] ~= '' then
    allow_overage = parse_safe_int(ARGV[2])
    if allow_overage ~= 0 and allow_overage ~= 1 then
        return {-2, 0, active_epoch}
    end
else
    local raw_allow = redis.call('HGET', KEYS[1], 'allow_overage')
    allow_overage = parse_safe_int(raw_allow)
    if allow_overage ~= 0 and allow_overage ~= 1 then
        return {-1, 0, active_epoch}
    end
end

local overage_limit = nil
if ARGV[3] ~= nil and ARGV[3] ~= '' then
    overage_limit = parse_safe_int(ARGV[3])
    if not overage_limit or overage_limit > 0 then
        return {-2, 0, active_epoch}
    end
else
    local raw_limit = redis.call('HGET', KEYS[1], 'overage_limit')
    overage_limit = parse_safe_int(raw_limit)
    if not overage_limit or overage_limit > 0 then
        return {-1, 0, active_epoch}
    end
end

if allow_overage == 0 then
    if balance < 0 or requested > balance then
        return {0, balance, active_epoch}
    end
end

local new_balance = balance - requested
if new_balance >= MAX_SAFE_INT or new_balance <= MIN_SAFE_INT then
    if allow_overage == 1 and new_balance <= MIN_SAFE_INT then
        return {0, balance, active_epoch}
    end
    return {-1, 0, active_epoch}
end

if allow_overage == 1 and new_balance < overage_limit then
    return {0, balance, active_epoch}
end

local formatted_balance = string.format("%.0f", new_balance)
redis.call('HSET', KEYS[1], 'balance', formatted_balance)
return {1, new_balance, active_epoch}
