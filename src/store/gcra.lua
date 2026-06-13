-- Atomic GCRA rate-limit decision, executed entirely inside Redis.
--
-- Running the read-modify-write of the theoretical arrival time (TAT) as a
-- single Lua script is what makes the limit correct across many service
-- instances: Redis executes the script atomically, so two instances checking
-- the same key cannot both observe the old TAT and both admit. The decision is
-- computed in nanoseconds, identically to the Rust `gcra::decide` function, so
-- the in-memory and Redis backends agree.
--
-- KEYS[1]  the rate-limit key.
-- ARGV[1]  emission interval in nanoseconds (period / limit).
-- ARGV[2]  burst tolerance in nanoseconds (interval * limit).
-- ARGV[3]  cost in units (>= 1).
-- ARGV[4]  current time in nanoseconds since the epoch.
--
-- Returns a 5-element array:
--   {allowed (0|1), new_tat_nanos, remaining, retry_after_nanos, reset_after_nanos}
-- All numbers are returned as decimal strings to preserve full precision; the
-- client parses them back into integers.

local interval  = tonumber(ARGV[1])
local tolerance = tonumber(ARGV[2])
local cost      = tonumber(ARGV[3])
local now       = tonumber(ARGV[4])

local increment = interval * cost

local stored = redis.call('GET', KEYS[1])
local tat = now
if stored then
  local parsed = tonumber(stored)
  if parsed and parsed > now then
    tat = parsed
  end
end

local new_tat  = tat + increment
local allow_at = new_tat - tolerance

local allowed
local result_tat
local retry_after
if now < allow_at then
  allowed = 0
  result_tat = tat
  retry_after = allow_at - now
else
  allowed = 1
  result_tat = new_tat
  retry_after = 0
  -- Persist the advanced TAT and expire the key once the bucket fully drains,
  -- so idle keys are reclaimed automatically. PEXPIRE takes milliseconds.
  local ttl_ms = math.ceil((new_tat - now) / 1000000)
  if ttl_ms < 1 then ttl_ms = 1 end
  redis.call('SET', KEYS[1], string.format('%.0f', new_tat), 'PX', ttl_ms)
end

local used = result_tat - now
if used < 0 then used = 0 end
local free = tolerance - used
if free < 0 then free = 0 end
local remaining = math.floor(free / interval)

local reset_after = result_tat - now
if reset_after < 0 then reset_after = 0 end

return {
  allowed,
  string.format('%.0f', result_tat),
  string.format('%.0f', remaining),
  string.format('%.0f', retry_after),
  string.format('%.0f', reset_after),
}
