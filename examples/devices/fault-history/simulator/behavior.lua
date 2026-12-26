return function(fixture)
    local first = fixture.blocks[1].address
    local ids = fixture.blocks[1].initial
    local selected = 1
    return function(req)
        if req.action == "overwrite" then ids = {ids[1]+3, ids[1]+2}; return true end
        if req.action == "duplicate" then ids = {ids[1], ids[1]}; return true end
        if req.fc == 16 and req.address == first+2 then
            if #req.values ~= 1 or req.values[1] > 1 then return {exception=3} end
            selected = 1+req.values[1]
            return {written=1}
        end
        if req.fc == 3 and req.address == first and req.quantity == 2 then return ids end
        if req.fc == 3 and req.address == first+3 and req.quantity == 2 then
            return {ids[selected], 10-selected}
        end
        return {exception=2}
    end
end
