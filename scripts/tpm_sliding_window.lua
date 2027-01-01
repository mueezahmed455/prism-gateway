-- Atomic sliding-window TPM reservation (KEYS[1] = tenant ZSET key).
-- ARGV: [1] now_ms, [2] window_ms, [3] limit_tokens, [4] reserve_tokens, [5] member_id
-- Returns: {1, used_after_reserve} if allowed, or {0, current_used} if rejected.
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local reserve = tonumber(ARGV[4])
local member = ARGV[5]

redis.call("ZREMRANGEBYSCORE", key, "-inf", now_ms - window_ms)

local entries = redis.call("ZRANGE", key, 0, -1)
local used = 0
for _, entry in ipairs(entries) do
    local sep = string.find(entry, ":")
    if sep then
        used = used + tonumber(string.sub(entry, sep + 1))
    end
end

if used + reserve > limit then
    return {0, used}
end

redis.call("ZADD", key, now_ms, member .. ":" .. tostring(reserve))
redis.call("PEXPIRE", key, window_ms)
return {1, used + reserve}
