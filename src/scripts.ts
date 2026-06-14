/**
 * Lua scripts run with `EVAL`. Each multi-step state transition is expressed as
 * a single script so it executes atomically on the Redis server, preventing a
 * job from being lost or duplicated if the client dies mid-operation.
 */

/**
 * Promote due jobs from the delayed sorted set into the stream.
 *
 * KEYS[1] = delayed zset, KEYS[2] = stream
 * ARGV[1] = now (ms),     ARGV[2] = limit
 * Returns the number of jobs promoted.
 */
export const PROMOTE_DELAYED = `
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
local promoted = 0
for i = 1, #due do
  local member = due[i]
  if redis.call('ZREM', KEYS[1], member) == 1 then
    redis.call('XADD', KEYS[2], '*', 'data', member)
    promoted = promoted + 1
  end
end
return promoted
`;

/**
 * Acknowledge and delete a successfully processed job from the stream.
 *
 * KEYS[1] = stream, KEYS[2] = group
 * ARGV[1] = stream entry id
 */
export const COMPLETE_JOB = `
redis.call('XACK', KEYS[1], KEYS[2], ARGV[1])
redis.call('XDEL', KEYS[1], ARGV[1])
return 1
`;

/**
 * Remove a job from the stream and schedule it for a future retry.
 *
 * KEYS[1] = stream, KEYS[2] = group, KEYS[3] = delayed zset
 * ARGV[1] = stream entry id, ARGV[2] = retry-at score, ARGV[3] = envelope json
 */
export const RETRY_JOB = `
redis.call('XACK', KEYS[1], KEYS[2], ARGV[1])
redis.call('XDEL', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[3], tonumber(ARGV[2]), ARGV[3])
return 1
`;

/**
 * Remove a job from the stream and append it to the dead-letter stream.
 *
 * KEYS[1] = stream, KEYS[2] = group, KEYS[3] = dead-letter stream
 * ARGV[1] = stream entry id, ARGV[2] = envelope json
 */
export const DEAD_LETTER_JOB = `
redis.call('XACK', KEYS[1], KEYS[2], ARGV[1])
redis.call('XDEL', KEYS[1], ARGV[1])
redis.call('XADD', KEYS[3], '*', 'data', ARGV[2])
return 1
`;
