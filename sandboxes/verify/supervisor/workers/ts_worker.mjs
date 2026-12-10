#!/usr/bin/env node
/**
 * Ephemeral UID-65533 TypeScript/JavaScript InvokeSequence worker (zero external deps).
 *
 * Launched by Supervisor under `node --disable-proto=delete` so solver modules cannot
 * pollute Object.prototype. Serializes ONLY exact plain primitives/arrays/plain objects;
 * class instances, Proxies, getters, and functions remain inside the worker as HandleRefs.
 */

import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import util from "node:util";

const JSON_STRINGIFY = JSON.stringify;
const FS_WRITE_FILE_SYNC = fs.writeFileSync;
const OBJ_GET_PROTO = Object.getPrototypeOf;
const OBJ_PROTO = Object.prototype;
const OBJ_OWN_KEYS = Object.keys;
const ARRAY_IS_ARRAY = Array.isArray;
const IS_PROXY = util.types.isProxy;

class HandleTable {
  constructor() {
    this.items = new Map();
    this.nextId = 1;
  }

  put(obj) {
    const hid = `h_${this.nextId++}`;
    this.items.set(hid, obj);
    const name = obj && obj.constructor && obj.constructor.name ? String(obj.constructor.name) : typeof obj;
    return { kind: "handle", handle_id: hid, type_name: name };
  }

  get(handleId) {
    if (!this.items.has(handleId)) {
      throw new Error(`unknown handle_id: ${handleId}`);
    }
    return this.items.get(handleId);
  }
}

function decode(val, handles) {
  switch (val.kind) {
    case "null":
      return null;
    case "bool":
    case "int":
    case "float":
    case "str":
      return val.value;
    case "bytes":
      return Buffer.from(val.b64, "base64");
    case "list":
      return val.items.map((item) => decode(item, handles));
    case "map": {
      const obj = Object.create(null);
      for (const entry of val.entries) {
        obj[entry.key] = decode(entry.value, handles);
      }
      return obj;
    }
    case "handle":
      return handles.get(val.handle_id);
    default:
      throw new Error(`unsupported TypedValue kind: ${val.kind}`);
  }
}

function encode(obj, handles, depth = 0) {
  if (depth > 32) return handles.put(obj);
  if (obj === null || obj === undefined) return { kind: "null" };
  const t = typeof obj;
  if (t === "boolean") return { kind: "bool", value: obj };
  if (t === "string") return { kind: "str", value: obj };
  if (t === "number") {
    if (!Number.isFinite(obj)) return { kind: "str", value: String(obj) };
    if (Number.isSafeInteger(obj) && !Object.is(obj, -0)) return { kind: "int", value: obj };
    return { kind: "float", value: obj };
  }
  if (t !== "object" || IS_PROXY(obj)) return handles.put(obj);
  if (obj instanceof Uint8Array) {
    return { kind: "bytes", b64: Buffer.from(obj).toString("base64") };
  }
  if (ARRAY_IS_ARRAY(obj) && OBJ_GET_PROTO(obj) === Array.prototype) {
    return { kind: "list", items: obj.map((item) => encode(item, handles, depth + 1)) };
  }
  const proto = OBJ_GET_PROTO(obj);
  if (proto === OBJ_PROTO || proto === null) {
    const entries = [];
    for (const key of OBJ_OWN_KEYS(obj)) {
      const desc = Object.getOwnPropertyDescriptor(obj, key);
      if (!desc || typeof desc.get === "function") return handles.put(obj);
      entries.push({ key, value: encode(desc.value, handles, depth + 1) });
    }
    return { kind: "map", entries };
  }
  return handles.put(obj);
}

async function resolveModule(workdir, moduleName, symbol) {
  const absPath = path.isAbsolute(moduleName) ? moduleName : path.resolve(workdir, moduleName);
  const mod = await import(pathToFileURL(absPath).href);
  let target = mod;
  if (symbol) {
    for (const part of symbol.split(".")) {
      target = target[part];
    }
  }
  return target;
}

async function main() {
  const spec = JSON.parse(fs.readFileSync(0, "utf8"));
  const workdir = String(spec.workdir);
  const steps = Array.isArray(spec.steps) ? spec.steps : [];
  const resultFd = typeof spec.result_fd === "number" ? spec.result_fd : null;
  const resultFile = spec.result_file ? String(spec.result_file) : null;

  const handles = new HandleTable();
  const results = [];
  let allOk = true;

  for (const step of steps) {
    const stepId = String(step.step_id);
    const op = String(step.op);
    try {
      if (Array.isArray(step.kwargs) && step.kwargs.length > 0) {
        throw new Error("typescript invoke worker does not support keyword arguments (pass positional args)");
      }
      const args = (step.args || []).map((a) => decode(a, handles));
      let val;
      if (op === "call_module") {
        const fn = await resolveModule(workdir, String(step.module), String(step.symbol || ""));
        val = await fn(...args);
      } else if (op === "construct") {
        const Ctor = await resolveModule(workdir, String(step.module), String(step.symbol || ""));
        val = new Ctor(...args);
      } else if (op === "call_method") {
        val = await handles.get(String(step.handle_id))[String(step.symbol)](...args);
      } else if (op === "get_attr") {
        const obj = step.handle_id
          ? handles.get(String(step.handle_id))
          : await resolveModule(workdir, String(step.module), "");
        val = obj[String(step.symbol)];
      } else if (op === "set_attr") {
        handles.get(String(step.handle_id))[String(step.symbol)] = args[0];
        val = null;
      } else {
        throw new Error(`unknown op: ${op}`);
      }
      results.push({ step_id: stepId, ok: true, value: encode(val, handles), error: null });
    } catch (err) {
      allOk = false;
      const errType = err && err.name ? String(err.name) : "Error";
      const errMsg = err && err.message ? String(err.message) : String(err);
      results.push({
        step_id: stepId,
        ok: false,
        value: null,
        error: { kind: "exception", exc_type: errType, message: errMsg.slice(0, 2000) },
      });
    }
  }

  const payload = JSON_STRINGIFY({ ok: allOk, results });
  if (resultFd !== null) {
    FS_WRITE_FILE_SYNC(resultFd, payload, "utf8");
  } else if (resultFile !== null) {
    FS_WRITE_FILE_SYNC(resultFile, payload, "utf8");
  }
}

main().catch((err) => {
  process.stderr.write(`${err && err.stack ? err.stack : err}\n`);
  process.exit(1);
});
