// Runs docs/architecture_explainer.html's script against a minimal fake DOM and drives every interaction.
const fs = require("fs"), vm = require("vm"), path = require("path");
const html = fs.readFileSync(path.join(__dirname, "../docs/architecture_explainer.html"), "utf8");
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];
const all = [];
class El {
  constructor(tag) { this.tag = tag; this.children = []; this.dataset = {}; this.attrs = {}; this.listeners = {}; this._cls = new Set(); this.style = {}; this._html = ""; this.textContent = ""; all.push(this); }
  appendChild(c) { this.children.push(c); c.parent = this; return c; }
  setAttribute(k, v) { this.attrs[k] = v; if (k === "class") this._cls = new Set(String(v).split(/\s+/).filter(Boolean)); }
  addEventListener(t, f) { (this.listeners[t] = this.listeners[t] || []).push(f); }
  fire(t, ev) { (this.listeners[t] || []).forEach((f) => f(ev || { target: this })); }
  get classList() { const s = this._cls; return { add: (c) => s.add(c), remove: (c) => s.delete(c), contains: (c) => s.has(c), toggle: (c, on) => { (on === undefined ? !s.has(c) : on) ? s.add(c) : s.delete(c); } }; }
  set className(v) { this._cls = new Set(String(v).split(/\s+/).filter(Boolean)); } get className() { return [...this._cls].join(" "); }
  set innerHTML(v) { this._html = v; this.children = []; } get innerHTML() { return this._html; }
  getBoundingClientRect() { const i = all.indexOf(this); return { left: (i % 7) * 120, top: (i % 11) * 40, right: (i % 7) * 120 + 100, bottom: (i % 11) * 40 + 30, width: 100, height: 30 }; }
  querySelectorAll(sel) { return match(sel); }
  querySelector(sel) { return match(sel)[0] || null; }
}
function match(sel) {
  const nodes = all.filter((e) => e.tag === "button");
  if (sel === ".node") return nodes.filter((e) => e._cls.has("node"));
  const m = sel.match(/^\.node\[data-id='(.+)'\]$/); if (m) return nodes.filter((e) => e._cls.has("node") && e.dataset.id === m[1]);
  if (sel === "#viewSeg button") return segs;
  if (sel === "#chips .chip") return [];
  return [];
}
const segs = ["hack", "prod"].map((v) => { const b = new El("button"); b.dataset.v = v; return b; });
const byId = {};
const doc = { getElementById: (id) => byId[id] || (byId[id] = new El("div")), createElement: (t) => new El(t), createElementNS: (_, t) => new El(t), querySelectorAll: (s) => match(s), querySelector: (s) => match(s)[0] || null };
const sb = { document: doc, window: null, console, setInterval: (f) => { sb._tick = f; return 1; }, clearInterval() {}, getComputedStyle: () => ({ display: "block" }), addEventListener() {}, JSON, Object, Math };
sb.window = sb; vm.createContext(sb); vm.runInContext(script, sb);
const X = sb.__explainer, nodes = all.filter((e) => e._cls.has("node"));
if (nodes.length !== 21) throw new Error("expected 21 nodes, got " + nodes.length);
const paths = () => byId.edges.children.length;
if (paths() !== 34) throw new Error("expected 34 edge paths, got " + paths());
nodes[3].fire("click"); if (X.S.sel !== nodes[3].dataset.id) throw new Error("click did not select");
if (!byId.detail.innerHTML.includes(nodes[3].textContent)) throw new Error("detail panel not updated");
const on = () => byId.edges.children.filter((p) => p.attrs.class.includes(" on")).length;
if (on() === 0) throw new Error("selected node should highlight its edges");
byId.next.fire("click"); byId.next.fire("click"); if (X.S.step !== 1) throw new Error("next did not advance");
const stepped = nodes.filter((n) => n._cls.has("step")).length; if (stepped < 2) throw new Error("story nodes not highlighted");
byId.play.fire("click"); sb._tick(); sb._tick(); sb._tick(); sb._tick(); sb._tick(); sb._tick(); sb._tick();
if (X.S.step !== 7) throw new Error("player did not reach the last step: " + X.S.step);
segs[1].fire("click", { target: segs[1] }); byId.viewSeg.fire("click", { target: segs[1] }); X.S.sel = "gateway"; X.paint();
if (!byId.detail.innerHTML.includes("Production target")) throw new Error("production view not shown");
byId.reset.fire("click"); if (X.S.step !== -1 || X.S.sel !== null) throw new Error("reset failed");
console.log("explainer smoke ok: 21 nodes, 34 edges, select/step/play/view/reset all work");
