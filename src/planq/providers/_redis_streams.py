"""Atomic Redis stream operations used at worker startup."""

from typing import Final

# Read RESP2 field/value pairs by name across Redis versions.
_FIELDS = """
local function field(row, name)
    for i = 1, #row, 2 do
        if row[i] == name then return row[i+1] end
    end
end
"""

# Keep the group check and creation in one Redis operation. A concurrent
# starter will see the group created by its predecessor.
BIND_GROUP: Final[str] = (
    _FIELDS
    + """
local stream = KEYS[1]
if redis.call('EXISTS', stream) == 1 then
    local groups = redis.call('XINFO', 'GROUPS', stream)
    if #groups > 1 then return false end
    if #groups == 1 then return field(groups[1], 'name') end
end
redis.call('XGROUP', 'CREATE', stream, ARGV[1], '0', 'MKSTREAM')
return ARGV[1]
"""
)

# Recheck ownership in each atomic operation. ACKED alone will trim
# unread entries if the last group disappeared between Redis calls.
_GUARD = (
    _FIELDS
    + """
local stream, group = KEYS[1], ARGV[1]
local groups = redis.call('XINFO', 'GROUPS', stream)
if #groups ~= 1 or field(groups[1], 'name') ~= group then return 0 end
"""
)

# MINID is exclusive. With no pending work at or below the cursor, remove
# the cursor itself separately to avoid rounding 64-bit IDs in Lua.
TRIM_HISTORY: Final[str] = (
    _GUARD
    + """
local cursor = field(groups[1], 'last-delivered-id')
if cursor == '0-0' then return 0 end
if ARGV[2] == '1' then
    return redis.call('XTRIM', stream, 'MAXLEN', '=', 0, 'ACKED')
end
local oldest = redis.call('XPENDING', stream, group, '-', cursor, 1)
if #oldest > 0 then
    return redis.call('XTRIM', stream, 'MINID', '=', oldest[1][1])
end
local removed = redis.call('XTRIM', stream, 'MINID', '=', cursor)
return removed + redis.call('XDEL', stream, cursor)
"""
)

# Before Redis 7.2 an empty poll does not refresh idle. The presence
# of inactive distinguishes the new semantics even on an empty queue.
PRUNE_CONSUMERS: Final[str] = (
    _GUARD
    + """
local current, threshold = ARGV[2], tonumber(ARGV[3])
local removed = 0
for _, consumer in ipairs(redis.call('XINFO', 'CONSUMERS', stream, group)) do
    local name = field(consumer, 'name')
    if field(consumer, 'inactive') ~= nil
        and field(consumer, 'idle') >= threshold
        and field(consumer, 'pending') == 0
        and name ~= current then
        redis.call('XGROUP', 'DELCONSUMER', stream, group, name)
        removed = removed + 1
    end
end
return removed
"""
)
