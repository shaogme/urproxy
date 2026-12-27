-- Same application data, header length and content oracle; close only the downstream.
local source = assert(debug.getinfo(1, 'S').source:match('^@(.*/)'))
dofile(source .. 'workload.lua')
local base_request = request
function request()
  local header = 'Connection: close\r\n'
  local result, count = base_request():gsub('X%-Pad: ' .. string.rep('x', #header), header .. 'X-Pad: ', 1)
  assert(count == 1, 'not enough padding for downstream keepalive ablation')
  return result
end
