local adapter = {}
function adapter.directory()
    local r, e = control.await("directory", {})
    if not r then return nil, e end
    local f = r.steps[1].read_fields
    return {tostring(f.latest), tostring(f.older)}
end
function adapter.read(i)
    local r, e = control.await("snapshot", {index=i-1})
    if not r then return nil, nil, e end
    local f = r.steps[2].read_fields
    return f, tostring(f.seq)
end
local n, err = history.sync("event", adapter, 2)
assert(n, err and err.code or "history error")
