local storage = {}

redis = {
    call = function(cmd, key, ...)
        local a = {...}
        if cmd == "EXISTS" then
            return (storage[key] ~= nil) and 1 or 0
        elseif cmd == "HGET" then
            local field = a[1]
            if not storage[key] then return nil end
            return storage[key][field]
        elseif cmd == "HSET" then
            storage[key] = storage[key] or {}
            for i = 1, #a, 2 do
                storage[key][a[i]] = tostring(a[i+1])
            end
            return 1
        elseif cmd == "EXPIRE" then
            if storage[key] ~= nil then
                storage[key]["__ttl"] = tostring(a[1])
                return 1
            end
            return 0
        elseif cmd == "PEXPIRE" then
            if storage[key] ~= nil then
                storage[key]["__pttl_ms"] = tostring(a[1])
                return 1
            end
            return 0
        elseif cmd == "DEL" then
            if storage[key] ~= nil then
                storage[key] = nil
                return 1
            end
            return 0
        end
        error("unsupported command: " .. tostring(cmd))
    end
}

local mode = arg[1]
local scriptPath = arg[2]
local setupLua = arg[3] or ""
local inspectKey = arg[4] or ""
local inspectField = arg[5] or ""

if setupLua ~= "" then
    local setupFn, setupErr = load(setupLua)
    if not setupFn then
        io.stderr:write("setup error: " .. tostring(setupErr) .. "\n")
        os.exit(1)
    end
    setupFn()
end

local idx = 6
local nkeys = tonumber(arg[idx]) or 0
idx = idx + 1
KEYS = {}
for i = 1, nkeys do
    KEYS[i] = arg[idx]
    idx = idx + 1
end

local nargs = tonumber(arg[idx]) or 0
idx = idx + 1
ARGV = {}
for i = 1, nargs do
    ARGV[i] = arg[idx]
    idx = idx + 1
end

local fn, err = loadfile(scriptPath)
if not fn then
    io.stderr:write("loadfile error: " .. tostring(err) .. "\n")
    os.exit(1)
end

local res = fn()

if mode == "int_array" then
    if type(res) == "table" then
        local out = "["
        for i, v in ipairs(res) do
            if i > 1 then out = out .. "," end
            out = out .. tostring(v)
        end
        out = out .. "]"
        print(out)
    else
        print("[" .. tostring(res) .. "]")
    end
elseif mode == "string_array" then
    if type(res) == "table" then
        local out = "["
        for i, v in ipairs(res) do
            if i > 1 then out = out .. "," end
            out = out .. string.format("%q", tostring(v))
        end
        out = out .. "]"
        print(out)
    else
        print("[" .. string.format("%q", tostring(res)) .. "]")
    end
elseif mode == "inspect_field" then
    local status = res
    if type(res) == "table" then
        status = res[1]
    end
    local field_val = ""
    if storage[inspectKey] and storage[inspectKey][inspectField] ~= nil then
        field_val = tostring(storage[inspectKey][inspectField])
    end
    print(string.format("%d|%s", status, field_val))
else
    io.stderr:write("unknown mode: " .. tostring(mode) .. "\n")
    os.exit(1)
end
