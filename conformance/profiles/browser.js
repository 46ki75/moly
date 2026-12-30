// Compare own keys directly: JSON serialization would hide extra undefined fields.
function equal(actual, expected) {
    if (Object.is(actual, expected)) return true;
    if (!actual || !expected || typeof actual !== "object" || typeof expected !== "object" ||
        Array.isArray(actual) !== Array.isArray(expected)) return false;
    const keys = Reflect.ownKeys(expected);
    return Reflect.ownKeys(actual).length === keys.length &&
        keys.every(key => Object.hasOwn(actual, key) && equal(actual[key], expected[key]));
}

async function run() {
    const { init, resolveProfile } = await import("./profiles.js");
    await init();
    const response = await fetch("./cases.json");
    if (!response.ok) return false;
    const cases = await response.json();
    if (!Array.isArray(cases) || !cases.length) return false;

    for (const { catalog, name, bindings, expected } of cases) {
        let result;
        try {
            result = resolveProfile(catalog, name, bindings);
        } catch (error) {
            if (error instanceof Error && typeof expected === "string" &&
                error.message === expected) continue;
            return false;
        }
        if (!expected || typeof expected !== "object" || Array.isArray(expected)) return false;
        if (!equal(result, expected)) return false;
    }

    const stores = { provider: "gateway", sessionStore: "workspace", credentialStore: "account" };
    const work = { ...stores, model: "family/model" };
    const host = { ...stores, id: "host" };
    const resolved = resolveProfile({ work }, "work", { work: host });
    if (Object.getPrototypeOf(resolved) !== null ||
        !equal(resolved, { name: "work", ...work, binding: "host" })) return false;

    // Missing fields must stay absent even in a page with inherited defaults.
    if (Object.hasOwn(Object.prototype, "credentialRef")) return false;
    Object.defineProperty(Object.prototype, "credentialRef", {
        configurable: true, value: "ambient",
    });
    try {
        const keyless = resolveProfile({ work }, "work", { work: host });
        if ("credentialRef" in keyless || !equal(keyless, resolved)) return false;
    } finally {
        delete Object.prototype.credentialRef;
    }

    let called = false;
    // Repeated references should not expand into unbounded serialized input.
    // The final malformed entry must not be visited after exhausting the budget.
    const repeated = { ...work, model: "x".repeat(256) };
    const many = Object.create(null);
    for (let i = 0; i < 1024; i++) many[i] = repeated;
    many.last = null;
    function rejected(catalog, name, bindings, reason) {
        try {
            resolveProfile(catalog, name, bindings);
        } catch (error) {
            return error instanceof Error && error.message === reason;
        }
        return false;
    }
    if (!rejected(many, "work", {}, "profile catalog exceeds 65536 bytes") ||
        !rejected({ work }, "work", many, "invalid profile bindings") ||
        !rejected({ work }, "x".repeat(65537), {}, "invalid profile name")) return false;

    // Exactly 64 KiB including multibyte UTF-8, then one byte over.
    const full = { work };
    for (let i = 0; i < 256; i++) full[i] = { ...work, model: "λ" };
    let room = 65536 - new TextEncoder().encode(JSON.stringify(full)).length;
    for (let i = 0; i < 256 && room > 0; i++) {
        const fill = Math.min(254, room);
        full[i].model += "x".repeat(fill);
        room -= fill;
    }
    if (room !== 0 || !equal(resolveProfile(full, "work", { work: host }), resolved)) return false;
    full[255].model += "x";
    if (!rejected(full, "work", {}, "profile catalog exceeds 65536 bytes")) return false;

    const accessor = { ...work, get credentialRef() { called = true; return undefined; } };
    const marker = "invalid-input-marker";
    for (const [profile, binding] of [
        [accessor, host],
        [{ ...work, credentialRef: undefined }, host],
        [{ ...work, model: Symbol(marker) }, host],
        [{ ...work, [Symbol(marker)]: marker }, host],
        [{ ...work, toJSON() { called = true; return work; } }, host],
        [{ ...work, model: { value: marker } }, host],
        [work, { ...host, id: [marker] }],
        [work, { ...host, credentialRef: marker }],
    ]) {
        try {
            resolveProfile({ work: profile }, "work", { work: binding });
        } catch (error) {
            if (error instanceof Error && typeof error.message === "string" &&
                error.message && !error.message.includes(marker)) continue;
        }
        return false;
    }
    return !called;
}

const passed = await run().catch(() => false);
await fetch(passed ? "./pass" : "./fail", { method: "POST" });
