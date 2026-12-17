"""Builds docs/architecture_explainer.html: a self-contained interactive page generated from sentinel.architecture."""
from __future__ import annotations

import json
import re
from pathlib import Path

from . import architecture as A

CRITERIA = ["Collect and Verify", "Validate and Heal", "Govern and Protect", "Discover and Act", "AI copilot", "Responsible AI"]


def typo(s: str) -> str:
    """Typographic punctuation for text people read (curly apostrophes and quotation marks)."""
    s = re.sub(r"(?<=\w)'(?=\w)", "\u2019", s)
    s = re.sub(r"(?<![\w])'([^']+)'", "\u201c\\1\u201d", s)
    return s


def data() -> dict:
    d = A.to_json()
    for c in d["components"]:
        for k in ("role", "hack", "prod", "innov", "demo"):
            c[k] = typo(c[k])
    for st in d["story"]:
        st["text"], st["title"] = typo(st["text"]), typo(st["title"])
    return d


TEMPLATE = r'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Sentinel architecture explainer</title>
<meta name="claude:search" content="Interactive architecture explainer for Sentinel, a data trust control tower. Click any component to see what it does, what is built for the hackathon versus production, and what is new. Includes a step-by-step player that follows one incident (API rate limit rejects purchase events) from detection to a released audience, and criteria chips that highlight components per acceptance criterion.">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<style>
:root{--bg:#f6f3ee;--surface:#ffffff;--surface2:#efeae1;--text:#1d1b18;--muted:#6a645b;--line:#ddd6ca;--brand:#c62828;--brand-soft:#fbe4e2;--sentinel:#1f4f8f;--sentinel-soft:#e3edf9;--data:#6a645b;--observe:#2b6cb0;--control:#c62828;--ok:#1f8a4c;color-scheme:light;
 box-sizing:border-box;padding-top:env(safe-area-inset-top,0px);padding-bottom:env(safe-area-inset-bottom,0px)}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){--bg:#131210;--surface:#1d1b18;--surface2:#282521;--text:#f2eee7;--muted:#a69f94;--line:#38342d;--brand:#ef6b64;--brand-soft:#3a1f1d;--sentinel:#7fb0ee;--sentinel-soft:#1b2a3d;--data:#a69f94;--observe:#6aa7f5;--control:#ef6b64;--ok:#4cc38a;color-scheme:dark}}
:root[data-theme="dark"]{--bg:#131210;--surface:#1d1b18;--surface2:#282521;--text:#f2eee7;--muted:#a69f94;--line:#38342d;--brand:#ef6b64;--brand-soft:#3a1f1d;--sentinel:#7fb0ee;--sentinel-soft:#1b2a3d;--data:#a69f94;--observe:#6aa7f5;--control:#ef6b64;--ok:#4cc38a;color-scheme:dark}
html{scroll-padding-top:env(safe-area-inset-top,0px)}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font:15px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
button{font:inherit;color:inherit;cursor:pointer}
button:focus-visible{outline:3px solid var(--observe);outline-offset:2px}
.wrap{max-width:1240px;margin:0 auto;padding:20px 16px 60px}
h1{font-size:26px;margin:0 0 4px}h2{font-size:15px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted);margin:26px 0 10px}
.lead{color:var(--muted);max-width:820px;margin:0 0 14px}
.bar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:12px 0}
.seg{display:inline-flex;border:1px solid var(--line);border-radius:999px;overflow:hidden;background:var(--surface)}
.seg button{border:0;background:none;padding:6px 14px;font-size:13px}.seg button.on{background:var(--text);color:var(--bg)}
.chip{border:1px solid var(--line);background:var(--surface);border-radius:999px;padding:5px 12px;font-size:13px}.chip.on{background:var(--sentinel);color:#fff;border-color:var(--sentinel)}
.board{position:relative;display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:14px;align-items:start;padding:14px;background:var(--surface);border:1px solid var(--line);border-radius:18px}
.layer{border:1px dashed var(--line);border-radius:14px;padding:10px;background:var(--surface2);min-width:0}
.layer.sentinel{background:var(--sentinel-soft);border-color:var(--sentinel)}
.layer h3{margin:0 0 2px;font-size:13px}.layer p{margin:0 0 8px;font-size:11.5px;color:var(--muted);line-height:1.35}
.node{display:block;width:100%;text-align:left;border:1px solid var(--line);background:var(--surface);border-radius:10px;padding:8px 10px;margin-bottom:8px;font-size:13px;position:relative;z-index:2;transition:box-shadow .15s,transform .15s,opacity .15s}
.node:hover{box-shadow:0 3px 10px rgba(0,0,0,.14)}
.node.sel{border-color:var(--brand);box-shadow:0 0 0 3px var(--brand-soft);font-weight:600}
.node.dim{opacity:.28}.node.hl{border-color:var(--sentinel);box-shadow:0 0 0 3px var(--sentinel-soft)}
.node.step{border-color:var(--control);box-shadow:0 0 0 3px var(--brand-soft);transform:scale(1.02)}
svg.edges{position:absolute;inset:0;width:100%;height:100%;pointer-events:none;z-index:1;overflow:visible}
.edge{fill:none;stroke-width:1.6;opacity:.35}.edge.data{stroke:var(--data)}.edge.observe{stroke:var(--observe);stroke-dasharray:5 4}.edge.control{stroke:var(--control);stroke-width:2.4}
.edge.on{opacity:1;stroke-width:2.6}.edge.off{display:none}
.legend{display:flex;gap:16px;flex-wrap:wrap;font-size:12.5px;color:var(--muted);margin-top:8px}.legend i{display:inline-block;width:26px;border-top:2px solid;vertical-align:middle;margin-right:6px}
.grid{display:grid;grid-template-columns:minmax(0,1.1fr) minmax(0,1fr);gap:16px;margin-top:6px}
.panel{background:var(--surface);border:1px solid var(--line);border-radius:16px;padding:16px 18px;min-width:0}
.panel h3{margin:0 0 4px;font-size:18px}.tag{display:inline-block;border-radius:6px;padding:1px 8px;font-size:11.5px;font-weight:600;background:var(--sentinel-soft);color:var(--sentinel);margin:0 6px 6px 0}
.kv{margin:10px 0}.kv b{display:block;font-size:11.5px;text-transform:uppercase;letter-spacing:.05em;color:var(--muted)}
.links{display:flex;flex-wrap:wrap;gap:6px}.links button{border:1px solid var(--line);background:var(--surface2);border-radius:8px;padding:2px 9px;font-size:12.5px}
.player .cap{min-height:96px}.player .ttl{font-weight:700;font-size:16px}.dots{display:flex;gap:6px;margin:8px 0}.dots i{flex:1;height:5px;border-radius:9px;background:var(--line)}.dots i.on{background:var(--control)}
.ctl{display:flex;gap:8px;flex-wrap:wrap}.ctl button{border:1px solid var(--line);background:var(--surface2);border-radius:10px;padding:7px 14px}.ctl button.p{background:var(--brand);border-color:var(--brand);color:#fff}
@media (max-width:980px){.board{grid-template-columns:minmax(0,1fr)}svg.edges{display:none}.grid{grid-template-columns:minmax(0,1fr)}}
@media (prefers-reduced-motion:reduce){.node{transition:none}}
</style>
</head>
<body>
<div class="wrap">
  <h1>Sentinel: from event to trusted decision</h1>
  <p class="lead">Events flow left to right. Sentinel never sits in the data path. It <b>observes</b> every stage and <b>acts only after a human approves</b>. Click any component, follow the incident story, or filter by the requirement you care about.</p>
  <div class="bar" role="group" aria-label="View">
    <div class="seg" id="viewSeg"><button class="on" data-v="hack">Hackathon build</button><button data-v="prod">Production target</button></div>
    <span class="muted" style="color:var(--muted);font-size:13px">Requirement:</span><span id="chips"></span>
  </div>
  <div class="board" id="board"><svg class="edges" id="edges" aria-hidden="true"></svg></div>
  <div class="legend"><span><i style="border-color:var(--data)"></i>events move</span><span><i style="border-color:var(--observe);border-top-style:dashed"></i>Sentinel observes</span><span><i style="border-color:var(--control);border-top-width:3px"></i>Sentinel acts after human approval</span></div>
  <div class="grid">
    <div class="panel" id="detail" aria-live="polite"></div>
    <div class="panel player"><h3>Follow one incident</h3><div class="dots" id="dots"></div><div class="cap" id="cap"></div>
      <div class="ctl"><button id="prev">Back</button><button class="p" id="play">Play</button><button id="next">Next</button><button id="reset">Clear</button></div></div>
  </div>
</div>
<script>
(function(){
"use strict";
const D=__DATA__;
const CRIT=__CRIT__;
const $=id=>document.getElementById(id);
const byId=Object.fromEntries(D.components.map(c=>[c.id,c]));
const S={view:"hack",sel:null,crit:null,step:-1,timer:null};
function build(){const b=$("board");D.layers.forEach(l=>{const d=document.createElement("div");d.className="layer "+l.id;
  d.innerHTML="<h3>"+l.title+"</h3><p>"+l.blurb+"</p>";
  D.components.filter(c=>c.layer===l.id).forEach(c=>{const n=document.createElement("button");n.className="node";n.dataset.id=c.id;n.textContent=c.name;
    n.setAttribute("aria-label",c.name+": "+c.role);n.addEventListener("click",()=>{stop();S.step=-1;S.sel=c.id;paint()});d.appendChild(n)});b.appendChild(d)});
 $("chips").innerHTML=CRIT.map(c=>"<button class='chip' data-c='"+c+"'>"+c+"</button>").join(" ");
 $("chips").addEventListener("click",e=>{const c=e.target.dataset&&e.target.dataset.c;if(!c)return;S.crit=S.crit===c?null:c;paint()});
 $("viewSeg").addEventListener("click",e=>{const v=e.target.dataset&&e.target.dataset.v;if(!v)return;S.view=v;paint()})}
function conn(id){return D.edges.filter(e=>e.a===id||e.b===id)}
function stepNodes(){return S.step>=0?D.story[S.step].nodes:[]}
function paint(){const act=stepNodes();
 document.querySelectorAll(".node").forEach(n=>{const id=n.dataset.id,c=byId[id];
  n.classList.toggle("sel",S.sel===id&&S.step<0);n.classList.toggle("step",act.includes(id));
  const crit=S.crit&&c.crit===S.crit;n.classList.toggle("hl",!!crit);
  const dim=(S.crit&&!crit)||(S.step>=0&&!act.includes(id));n.classList.toggle("dim",!!dim)});
 document.querySelectorAll("#viewSeg button").forEach(b=>b.classList.toggle("on",b.dataset.v===S.view));
 document.querySelectorAll("#chips .chip").forEach(b=>b.classList.toggle("on",b.dataset.c===S.crit));
 detail();player();edges()}
function detail(){const el=$("detail"),c=S.sel&&byId[S.sel];
 if(!c){el.innerHTML="<h3>Select a component</h3><p style='color:var(--muted)'>Each one shows what it does, how it is built for the hackathon and for production, what is new about it, and the moment it appears in the demo.</p>";return}
 const cs=conn(c.id),link=id=>"<button data-go='"+id+"'>"+byId[id].name+"</button>";
 const ins=[...new Set(cs.filter(e=>e.b===c.id).map(e=>e.a))],outs=[...new Set(cs.filter(e=>e.a===c.id).map(e=>e.b))];
 el.innerHTML="<h3>"+c.name+"</h3><span class='tag'>"+c.crit+"</span><span class='tag' style='background:var(--surface2);color:var(--muted)'>"+D.layers.find(l=>l.id===c.layer).title+"</span>"+
  "<div class='kv'><b>What it does</b>"+c.role+"</div>"+
  "<div class='kv'><b>"+(S.view==="hack"?"Built for the hackathon":"Production target")+"</b>"+(S.view==="hack"?c.hack:c.prod)+"</div>"+
  "<div class='kv'><b>What is new</b>"+c.innov+"</div><div class='kv'><b>Demo moment</b>"+c.demo+"</div>"+
  "<div class='kv'><b>Receives from</b><div class='links'>"+(ins.map(link).join("")||"<span style='color:var(--muted)'>nothing (a source)</span>")+"</div></div>"+
  "<div class='kv'><b>Sends to</b><div class='links'>"+(outs.map(link).join("")||"<span style='color:var(--muted)'>nothing (an end point)</span>")+"</div></div>";
 el.querySelectorAll("[data-go]").forEach(b=>b.addEventListener("click",()=>{S.sel=b.dataset.go;S.step=-1;paint()}))}
function player(){const n=D.story.length;$("dots").innerHTML=D.story.map((s,i)=>"<i class='"+(i<=S.step?"on":"")+"'></i>").join("");
 $("cap").innerHTML=S.step<0?"<div class='ttl'>Press Play or Next</div><p style='color:var(--muted)'>A promotion pushes demand over the API gateway’s rate limit. Watch how it travels from a silent failure to a released, consented audience.</p>":
  "<div class='ttl'>"+(S.step+1)+" of "+n+" · "+D.story[S.step].title+"</div><p>"+D.story[S.step].text+"</p>";
 $("play").textContent=S.timer?"Pause":"Play"}
function edges(){const svg=$("edges"),board=$("board");svg.innerHTML="";if(getComputedStyle(svg).display==="none")return;
 const br=board.getBoundingClientRect(),sel=S.sel,act=stepNodes();
 const el=id=>document.querySelector(".node[data-id='"+id+"']");
 D.edges.forEach(e=>{const A=el(e.a),B=el(e.b);if(!A||!B)return;
  const related=(S.step>=0&&(act.includes(e.a)&&act.includes(e.b)))||(S.step<0&&sel&&(e.a===sel||e.b===sel));
  const show=e.kind==="data"||related||(S.step>=0&&e.kind!=="observe"&&(act.includes(e.a)||act.includes(e.b)));
  const a=A.getBoundingClientRect(),b=B.getBoundingClientRect();
  const ax=a.left+a.width/2-br.left,ay=a.top+a.height/2-br.top,bx=b.left+b.width/2-br.left,by=b.top+b.height/2-br.top;
  let x1,y1,x2,y2,d;
  if(Math.abs(bx-ax)>Math.abs(by-ay)){x1=ax<bx?a.right-br.left:a.left-br.left;y1=ay;x2=ax<bx?b.left-br.left:b.right-br.left;y2=by;const m=(x1+x2)/2;d="M"+x1+" "+y1+" C"+m+" "+y1+" "+m+" "+y2+" "+x2+" "+y2}
  else{x1=ax;y1=ay<by?a.bottom-br.top:a.top-br.top;x2=bx;y2=ay<by?b.top-br.top:b.bottom-br.top;const m=(y1+y2)/2;d="M"+x1+" "+y1+" C"+x1+" "+m+" "+x2+" "+m+" "+x2+" "+y2}
  const p=document.createElementNS("http://www.w3.org/2000/svg","path");p.setAttribute("d",d);p.setAttribute("class","edge "+e.kind+(related?" on":"")+(show?"":" off"));
  const t=document.createElementNS("http://www.w3.org/2000/svg","title");t.textContent=byId[e.a].name+" to "+byId[e.b].name+(e.label?" ("+e.label+")":"");p.appendChild(t);svg.appendChild(p)})}
function go(i){S.step=Math.max(0,Math.min(D.story.length-1,i));S.sel=null;paint()}
function stop(){if(S.timer){clearInterval(S.timer);S.timer=null}}
$("next").addEventListener("click",()=>{stop();go(S.step+1)});$("prev").addEventListener("click",()=>{stop();go(S.step-1)});
$("reset").addEventListener("click",()=>{stop();S.step=-1;S.sel=null;S.crit=null;paint()});
$("play").addEventListener("click",()=>{if(S.timer){stop();paint();return}if(S.step>=D.story.length-1)S.step=-1;go(S.step+1);
 S.timer=setInterval(()=>{if(S.step>=D.story.length-1){stop();paint();return}go(S.step+1)},3600);paint()});
window.addEventListener("resize",edges);
build();S.sel="radar";paint();
window.__explainer={S,paint,go};
})();
</script>
</body>
</html>
'''


def build_html() -> str:
    return TEMPLATE.replace("__DATA__", json.dumps(data(), ensure_ascii=False)).replace("__CRIT__", json.dumps(CRITERIA))


if __name__ == "__main__":
    out = Path(__file__).resolve().parent.parent / "docs" / "architecture_explainer.html"
    out.write_text(build_html(), encoding="utf-8")
    print("wrote", out, f"{out.stat().st_size / 1024:.0f} KB")
