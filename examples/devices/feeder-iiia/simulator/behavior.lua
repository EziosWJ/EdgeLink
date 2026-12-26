-- One instance per fixture. All addresses are zero-based holding registers.
return function(fixture)
    local blocks = {}
    for _, block in ipairs(fixture.blocks) do
        blocks[block.address] = block
    end
    local preset = {
        [2] = blocks[8121].initial,
        [3] = {3,381,382,383,82,84,86,550,0,0,2026,2,3,14,15,16}
    }
    local code = blocks[8166].initial[1]
    local snapshot = preset[code]

    return function(req)
        if req.action == "select_overcurrent" then
            code = 3
            return
        end
        if req.fc == 16 then
            if req.address ~= 8120 or #req.values ~= 1 then return {exception=2} end
            if req.values[1] ~= blocks[8120].allowed_values[1] then return {exception=3} end
            snapshot = preset[code]
            return {written=1}
        end
        if req.fc ~= 3 then return {exception=1} end
        for start, block in pairs(blocks) do
            local offset = req.address - start
            if block.access == "ro" and offset >= 0 and req.quantity > 0
                and offset + req.quantity <= #block.initial then
                local words = block.initial
                if start == 8121 then words = snapshot end
                if start == 8166 then words = {code} end
                local result = {}
                for i = 1, req.quantity do result[i] = words[offset+i] end
                return result
            end
        end
        return {exception=2}
    end
end
