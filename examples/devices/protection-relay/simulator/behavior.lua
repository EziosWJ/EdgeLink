return function(fixture)
    local block = fixture.blocks[1]
    return function(req)
        if req.fc ~= 3 then return {exception=1} end
        if req.address ~= block.address or req.quantity ~= 1 then return {exception=2} end
        return block.initial
    end
end
