local p = point.get("status_word")
if p and p.quality == "good" and bit32.band(p.value, 4) ~= 0 then
    assert(record.save("trip", {word=p.value, bit=2}))
end
