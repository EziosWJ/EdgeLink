local sample = point.get("volts")
if sample and sample.quality == "good" then
    log.info("F01", {volts=sample.value})
end
