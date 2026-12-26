-- directory() returns stable identities newest first, read(i) returns
-- data, identity, error for the adapter's one-based directory position.
local checkpoint, commit = record.checkpoint, record.commit
local function sync(kind, adapter, batch)
    batch = batch or 4
    assert(batch >= 1 and batch <= 16 and batch == math.floor(batch))
    local anchor, err = checkpoint(kind)
    if err then return nil, err end
    local count = 0
    for scan = 1, 3 do
        local ids, problem = adapter.directory()
        if not ids then return nil, problem end
        local stop = #ids + 1
        local seen = {}
        for i, id in ipairs(ids) do
            if type(id) ~= "string" or id == "" or seen[id] then
                return nil, {code="InvalidIdentity", index=i}
            end
            seen[id] = true
            if id == anchor then stop = i end
        end
        if anchor and stop > #ids then
            return nil, {code="AnchorLost", anchor=anchor, newest=ids[1], oldest=ids[#ids]}
        end
        local moved = false
        for i = stop-1, 1, -1 do
            if count >= batch then return count, nil, true end
            local data, id, failure
            for retry = 1, 3 do
                data, id, failure = adapter.read(i)
                if data or not failure or not failure.retryable or failure.code == "UnknownTimeout" then break end
            end
            if not data then return nil, failure or {code="ReadFailed"} end
            if id ~= ids[i] then moved = true; break end
            local ok, fault = commit(kind, data, {unique_key=id, checkpoint=id, expected_checkpoint=anchor})
            if not ok then return nil, fault end
            anchor = id
            count = count + 1
        end
        if not moved then return count, nil, false end
    end
    return nil, {code="DirectoryMoved", anchor=anchor}
end
history = {sync=sync}
