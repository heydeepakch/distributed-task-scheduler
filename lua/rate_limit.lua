-- Conceptual Lua Script for Rate Limiting (Fixed Window)

-- KEYS[1] = bucket_key (e.g., "rate:email_api")
-- ARGV[1] = max_requests
-- ARGV[2] = window_seconds
-- ARGV[3] = current_time_seconds

local current_count = redis.call('GET', KEYS[1])
current_count = tonumber(current_count) or 0

local max_requests = tonumber(ARGV[1])

if current_count < max_requests then
    -- ALLOWED: Increment the counter
    redis.call('INCR', KEYS[1])
    
    -- Set/reset the expiry to the window duration if it's a new window (count was 0)
    if current_count == 0 then
        redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
    end

    -- Return 1 (Allowed) and the new count
    return {1, current_count + 1}
else
    -- DENIED: Return 0 (Denied) and the current count
    return {0, current_count}
end