---@meta
-- EdgeLink business scripts only. Editor library, never execute or inline.
-- See internal/script/api.go, sandbox.go and internal/point/store.go.

---@alias EdgeScalar boolean|number|string
---@alias EdgeData EdgeScalar|EdgeData[]|table<string, EdgeData>
---@alias EdgeFields table<string, EdgeData>
---@alias EdgeQuality 'init'|'good'|'bad_comm'|'invalid'|'stale'|'paused'

---@class EdgePoint
---@field value? EdgeData
---@field raw? EdgeData
---@field quality EdgeQuality
---@field sampled_at? string RFC3339Nano
---@field last_good_value? EdgeData
---@field last_good_at? string RFC3339Nano

point = {}

---Cached snapshot. Invalid reference syntax raises an argument error.
---@param ref string Local point ID or device_id.point_id
---@return EdgePoint? snapshot
function point.get(ref) end

---Virtual points only.
---@param ref string
---@param value EdgeScalar
---@return boolean ok
---@return string? err
function point.set(ref, value) end

task = {}

---Enqueue one acquisition. Completion is asynchronous.
---@param task_id string
---@param device_id? string Defaults to the current device
---@return boolean ok
---@return string? err
function task.trigger(task_id, device_id) end

---Conditional tasks only.
---@param task_id string
---@param enabled boolean
---@param device_id? string
---@return boolean ok
---@return string? err
function task.enable(task_id, enabled, device_id) end

---@class EdgeExecuteOptions
---@field idempotency_key? string Up to 4096 bytes

control = {}

---Submit only. The ID carries no completion status or read fields.
---@param ctrl_id string Local control ID or device_id.control_id
---@param params EdgeFields Pass {} for no parameters
---@param opts? EdgeExecuteOptions
---@return string? exec_id
---@return string? err
function control.execute(ctrl_id, params, opts) end

state = {}

---Worker-local memory, lost on reload or restart.
---@param key string
---@return EdgeData? value
function state.get(key) end

---Up to 256 keys, 4096-byte data budget per value.
---@param key string
---@param value EdgeData|nil Pass nil to delete
---@return boolean ok
---@return string? err
function state.set(key, value) end

log = {}

---@param msg string
---@param fields? EdgeFields
function log.info(msg, fields) end

---@param msg string
---@param fields? EdgeFields
function log.warn(msg, fields) end

-- Only the sandbox subset, not the full Lua 5.2 library.
bit32 = {}

---@param ... integer
---@return integer
function bit32.band(...) end

---@param ... integer
---@return integer
function bit32.bor(...) end

---@param ... integer
---@return integer
function bit32.bxor(...) end

---@param value integer
---@return integer
function bit32.bnot(value) end

---@param value integer
---@param count integer
---@return integer
function bit32.lshift(value, count) end

---@param value integer
---@param count integer
---@return integer
function bit32.rshift(value, count) end

---@param value integer
---@param count integer
---@return integer
function bit32.lrotate(value, count) end

---@param value integer
---@param count integer
---@return integer
function bit32.rrotate(value, count) end
