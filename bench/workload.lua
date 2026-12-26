-- Closed loop: wrk does not expose a correlated raw latency per request.
-- Keep one outstanding ID per request; an unknown or replayed response fails the oracle.
local threads = {}
function setup(t)
  t:set("worker", #threads)
  threads[#threads+1] = t
end
function init(args)
  method = args[1]
  bodylen = tonumber(args[2])
  replylen = tonumber(args[3])
  headlen = tonumber(args[4])
  host = args[5]
  serial, good, bad = 0, 0, 0
  pending = {}
  body = string.rep("p", bodylen)
end
function request()
  local id = string.format("%08x", worker * 0x1000000 + serial)
  serial = serial + 1
  assert(serial < 0x1000000, "per-thread request ID space exhausted")
  pending[id] = true
  local head = method .. " /lab/" .. id .. "/" .. replylen .. " HTTP/1.1\r\nHost: " .. host .. "\r\n"
  if bodylen > 0 then head = head .. "Content-Length: " .. bodylen .. "\r\n" end
  head = head .. "X-Pad: "
  return head .. string.rep("x", headlen - #head - 4) .. "\r\n\r\n" .. body
end
function response(status, headers, body)
  local id = headers["X-Lab-Seq"]
  if status == 200 and id and pending[id] and #body == replylen and body == id .. string.rep("x", replylen-8) then
    good = good + 1
    pending[id] = nil
  else bad = bad + 1 end
end
function done(summary)
  local valid, invalid = 0, 0
  for _, t in ipairs(threads) do valid = valid + t:get("good"); invalid = invalid + t:get("bad") end
  local e = summary.errors
  io.write(string.format("LAB %d %d %d %d %d %d %d %d %d\n", summary.duration, summary.requests, valid, invalid, e.connect, e.read, e.write, e.status, e.timeout))
end
