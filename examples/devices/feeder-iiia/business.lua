-- F02: report changes without triggering an index write.
local fault = point.get("current_fault_code")
if not fault or fault.quality ~= "good" then
    log.warn("IIIA 当前故障代号不可用")
    return
end
log.info("IIIA 当前故障变化", { code = fault.value })
