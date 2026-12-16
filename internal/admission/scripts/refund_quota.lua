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

if #KEYS < 1 or not KEYS[1] or KEYS[1] == '' or #ARGV < 1 then
    return 0
end

local refund = parse_safe_int(ARGV[1])
if not refund or refund <= 0 then
    return 0
end

local expected_epoch = 0
if ARGV[2] ~= nil and ARGV[2] ~= '' then
    local parsed_epoch = parse_safe_int(ARGV[2])
    if not parsed_epoch or parsed_epoch < 0 then
        return 0
    end
    expected_epoch = parsed_epoch
end

local exists = redis.call('EXISTS', KEYS[1])
if exists == 0 then
    return 1
end

local raw_epoch = redis.call('HGET', KEYS[1], 'epoch')
local active_epoch = parse_safe_int(raw_epoch)
if not active_epoch or active_epoch < 0 then
    return 0
end
if expected_epoch > 0 and active_epoch ~= expected_epoch then
    return 0
end

local raw_balance = redis.call('HGET', KEYS[1], 'balance')
local balance = parse_safe_int(raw_balance)
if not balance then
    return 0
end

local new_balance = balance + refund
if new_balance >= MAX_SAFE_INT or new_balance <= MIN_SAFE_INT then
    return 0
end

local formatted_balance = string.format("%.0f", new_balance)
redis.call('HSET', KEYS[1], 'balance', formatted_balance)
return 1
