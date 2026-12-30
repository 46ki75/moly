// Ship next to wasm-bindgen's web module. No filesystem, environment or IPC.
import load, { resolveProfileJson } from "./moly_client.js";

export async function init() {
    await load();
}

// Stringifying an entire object would invoke accessors/toJSON, drop some
// fields (including undefined credentialRef), and expand repeated references
// without a bound. Encode only plain data, charging exact UTF-8 JSON bytes.
const limit = 65536;
const oversized = Symbol();
const encoder = new TextEncoder();

function encode(input) {
    let remaining = limit;
    const parts = [];
    function append(text) {
        remaining -= encoder.encode(text).length;
        if (remaining < 0) throw oversized;
        parts.push(text);
    }
    function string(value) {
        if (typeof value !== "string") throw new TypeError();
        if (value.length > remaining) throw oversized;
        append(JSON.stringify(value));
    }
    function record(object, table) {
        if (!object || typeof object !== "object") throw new TypeError();
        const prototype = Object.getPrototypeOf(object);
        if (prototype !== null && prototype !== Object.prototype) throw new TypeError();
        append("{");
        let first = true;
        for (const key of Reflect.ownKeys(object)) {
            if (!first) append(",");
            first = false;
            string(key);
            append(":");
            const field = Object.getOwnPropertyDescriptor(object, key);
            if (!field.enumerable || !Object.hasOwn(field, "value")) throw new TypeError();
            if (table) record(field.value, false);
            else string(field.value);
        }
        append("}");
    }
    try {
        record(input, true);
        return parts.join("");
    } catch (error) {
        // Leave validation order and public errors to Rust: catalog, name,
        // then host policy. Neither sentinel can ever parse as a table.
        return error === oversized ? " ".repeat(limit + 1) : "";
    }
}

/** bindings must come from the trusted host, never the requesting catalog. */
export function resolveProfile(catalog, name, bindings) {
    const key = typeof name === "string" && name.length <= 64 ? name : "";
    try {
        const result = JSON.parse(resolveProfileJson(encode(catalog), key, encode(bindings)));
        // A missing credentialRef must not resolve through Object.prototype.
        return Object.setPrototypeOf(result, null);
    } catch (error) {
        throw new Error(typeof error === "string" ? error : "profile resolution failed");
    }
}
