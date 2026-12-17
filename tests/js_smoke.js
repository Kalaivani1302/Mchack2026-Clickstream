// Runs the mobile app's real script under Node with a stub DOM.
// usage: node tests/js_smoke.js <live|sim> <baseUrl|-> <scenario>
const fs = require("fs"), vm = require("vm"), path = require("path");
const [,, mode, base, scenario] = process.argv;
const html = fs.readFileSync(path.join(__dirname, "../mobile/index.html"), "utf8");
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];
const els = {};
const mk = (id) => ({ id, style: {}, dataset: {}, classList: { add() {}, remove() {}, toggle() {} }, addEventListener() {}, innerHTML: "", textContent: "", className: "",
  value: ({ quota: "58", drop: "0", dup: "0", cquota: "120", burstN: "40", waven: "25", wavech: "email", uid: "c-demo-001" })[id] ?? "", checked: true, disabled: false });
const document = { getElementById: (id) => els[id] || (els[id] = mk(id)), querySelectorAll: () => [], addEventListener() {}, readyState: "complete", body: { dataset: {} } };
const sb = { document, console, crypto: globalThis.crypto, fetch: globalThis.fetch, setTimeout, clearTimeout, setInterval: () => 0, Date, Math, JSON, Promise, URL,
  localStorage: { getItem: () => null, setItem() {} }, __NO_BOOT__: true,
  location: mode === "live" ? { protocol: "http:", origin: base } : { protocol: "file:", origin: "null" } };
sb.window = sb;
vm.createContext(sb);
vm.runInContext(script, sb);
(async () => {
  const app = sb.window.__app;
  await app.boot();
  const out = { mode: app.S.mode };
  await app.scenarios[scenario](...(scenario === "wave" ? [25, process.argv[5] || "email"] : []));
  out.outbox = app.S.outbox.length; out.delivered = app.S.delivered;
  if (mode === "sim") {
    out.counts = app.Sim.counts; out.backfilled = app.Sim.backfilled; out.manifest = app.Sim.manifest.length; out.warehouse = app.Sim.wh.length; out.kafka = app.Sim.kafka.length;
    const r = app.Sim.replaySink(); out.replayed = r.replayed;
  }
  console.log("RESULT " + JSON.stringify(out));
  process.exit(0);
})().catch((e) => { console.error("ERR", e); process.exit(1); });
