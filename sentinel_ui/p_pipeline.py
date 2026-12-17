"""Pipeline & Sources: any source in, any warehouse out; send data through the real pipeline or load the demo week."""
from __future__ import annotations

import json

import pandas as pd
import streamlit as st

from sentinel import adapters, traffic
from sentinel.live import gateway_get
from sentinel.seed import reset_warehouse, seed_warehouse
from .common import callout, header, kpi, md, pill, show

DOT = """digraph G { rankdir=LR; bgcolor="transparent"; node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=11, color="#FBB912", fillcolor="#FFFFFF"];
 edge [color="#D81E26"]; app [label="Mobile app"]; pos [label="POS"]; loy [label="Loyalty platform"]; cmp [label="Campaign platform"]; con [label="Any other source\\n(connector spec)", style="rounded,dashed"];
 gw [label="Gateway\\nkeys · size · quota · ids"]; kafka [label="Kafka\\nConfluent Cloud"]; ld [label="Sink loader\\nidempotent · erasure-aware"]; wh [label="Warehouse\\nDuckDB · SQLite · (BigQuery stub)", fillcolor="#FBB912"];
 s [label="Sentinel\\n1 Collect · 2 Heal · 3 Govern · 4 Discover", fillcolor="#1D1D1B", fontcolor="white", color="#1D1D1B"]; ag [label="Agents\\nMonitor · Investigator\\nGovernance · Activation", fillcolor="#FFF6DA"];
 q [label="Approval queue\\n+ audit", fillcolor="#FDE8E9", color="#D81E26"]; p [label="A person", shape=ellipse, fillcolor="#E6F6EE", color="#1E9E5A"];
 app -> gw; pos -> gw; loy -> gw; cmp -> gw; con -> gw; gw -> kafka -> ld -> wh -> s; s -> ag; ag -> q [label="propose"]; q -> p; p -> q [label="approve"]; q -> gw [label="apply", style=dashed]; q -> wh [label="apply", style=dashed]; }"""
EXAMPLES = {"pos_receipts": {"receipts": [{"receipt_no": "R1001", "closed_at": "2026-12-17T10:15:00Z", "loyalty_ref": "c00042", "country": "CAN", "store": "S012", "total": 11.5, "currency": "CAD", "terminal": "T3"}]},
            "cdp_batch": {"events": [{"event_name": "Offer Activated", "timestamp_unixtime_ms": 1797000000000, "mpid": "c00042", "region": "US", "event_guid": "g-1",
                                      "custom_attributes": {"offer_id": "OFF-A", "campaign_id": "CMP-1", "channel": "in_app"}}]}}


def generate_panel(base: str, token: str | None):
    def run_gen(label, fn):
        try:
            with st.spinner(f"{label} ..."):
                out = fn()
            if out.get("outbox") is not None:
                st.session_state.outbox = out["outbox"]
            st.session_state.gen_msg = ("success", f"{label}: " + ", ".join(f"{k} {v}" for k, v in out.items() if k != "outbox"))
        except traffic.AdminRequired as e:
            st.session_state.gen_msg = ("error", str(e))
        except Exception as e:
            st.session_state.gen_msg = ("error", f"{label} failed ({type(e).__name__}: {e}). Is the gateway running at {base}?")
    st.caption("Each button sends events the way the phone app does. With the sink loader running they travel gateway → Kafka → warehouse; give the loader a moment, then press ↻ Refresh.")
    g = st.columns(4)
    if g[0].button("1 · Rate-limit story", key="gen_rate"):
        run_gen("Rate-limit story", lambda: traffic.rate_limit_story(base, token))
    if g[1].button("2 · Contract break", key="gen_drift"):
        run_gen("Contract break", lambda: traffic.contract_break(base))
    if g[2].button("3 · Sink trouble", key="gen_sink", help="Switches ON a 20% drop and 15% duplicate fault in the loader until cleared."):
        run_gen("Sink trouble", lambda: traffic.sink_trouble(base, token))
    if g[3].button("4 · Loyalty mismatch", key="gen_loyalty"):
        run_gen("Loyalty mismatch", lambda: traffic.loyalty_mismatch(base))
    w = st.columns(4)
    ch = w[0].selectbox("Campaign channel", list(traffic.WAVE), key="gen_channel")
    n = int(w[1].number_input("Customers", value=25, min_value=5, max_value=200, key="gen_customers"))
    if w[2].button("Send a campaign wave", key="gen_wave"):
        run_gen(f"Campaign wave ({ch})", lambda: traffic.campaign_wave(base, ch, n))
    waiting = len(st.session_state.get("outbox", []))
    if w[3].button(f"Replay {waiting} rejected events", key="gen_replay", disabled=not waiting):
        run_gen("Replay", lambda: traffic.replay(base, st.session_state.get("outbox", []), token))
    h = st.columns(2)
    if h[0].button("Clear sink faults", key="gen_clear"):
        run_gen("Faults cleared", lambda: traffic.set_faults(base, token))
    if h[1].button("Reset the gateway's data", key="gen_reset"):
        run_gen("Reset", lambda: {k: v for k, v in traffic.reset(base, token).items() if k == "reset"})
        st.session_state.outbox = []
    msg = st.session_state.get("gen_msg")
    if msg:
        (st.success if msg[0] == "success" else st.error)(msg[1])


def render(ctx):
    snap = ctx.snap
    header("Pipeline & Sources", "Any source in, any warehouse out")
    t1, t2, t3, t4, t5 = st.tabs(["Health", "Sources & destinations", "Connectors", "Send or load data", "Architecture"])
    with t1:
        sm = snap.summary
        if sm:
            c = st.columns(5)
            for col, (l, k) in zip(c, [("Expected (manifest)", "manifest"), ("Gateway requests", "attempts"), ("Read from Kafka", "kafka_log"), ("Landed", "raw_events"), ("Undecodable", "dead_letter")]):
                col.markdown(kpi(l, f"{sm[k]:,}", ""), unsafe_allow_html=True)
            lag = None
            if sm["last_landed"]:
                lag = (pd.Timestamp.now(tz="UTC").tz_localize(None) - pd.Timestamp(sm["last_landed"])).total_seconds()
            st.caption(f"Warehouse `{ctx.wh.describe()['url']}` · last landed {sm['last_landed'] or 'never'}" + (f" ({lag / 60:.0f} min ago)" if lag is not None else ""))
        else:
            callout(snap.error or "No summary available yet.", "amber")
        if ctx.gateway:
            stats = gateway_get(ctx.gateway["url"], "/v1/stats")
            if stats:
                st.markdown("#### Gateway")
                st.json(stats, expanded=False)
        else:
            st.caption("The gateway is not connected: set its URL in the sidebar to see live stats and apply quota changes.")
    with t2:
        w = snap.ls.st["warehouse"].drop_duplicates("event_id")
        man = snap.ls.st["manifest"].drop_duplicates("event_id")
        rows = []
        for src in sorted(set(w.source) | set(man.source)):
            rows.append(dict(source=src, expected=int((man.source == src).sum()), landed=int((w.source == src).sum()), customers=int(w[w.source == src].user_id.nunique()),
                             last_event=str(w[w.source == src].ts.max())[:19] if (w.source == src).any() else ""))
        st.markdown("#### Sources")
        show(pd.DataFrame(rows))
        st.markdown("#### Destinations")
        d = ctx.wh.describe()
        show(pd.DataFrame([dict(destination="DuckDB", status="supported", note="default; one writer, many readers" + (" (this one)" if d["kind"] == "duckdb" else "")),
                           dict(destination="SQLite", status="supported", note="zero-install alternative" + (" (this one)" if d["kind"] == "sqlite" else "")),
                           dict(destination="Files (JSONL)", status="supported", note="the gateway's local logs"),
                           dict(destination="BigQuery", status="adapter stub", note="same table layout; implement Warehouse.session()")]))
    with t3:
        st.write("A connector turns a source's own payload into the canonical event, and registers what the source says it sent. **A new source is a spec, not code.**")
        for name, c in adapters.PRESETS.items():
            with st.expander(f"{name} · source `{c.source}`"):
                st.code(f"curl -X POST http://127.0.0.1:8080/v1/connect/{name} -H 'X-Api-Key: <{c.source} key>' -H 'Content-Type: application/json' -d @payload.json", language="bash")
                st.json(EXAMPLES[name])
                st.write("**Mapping spec**")
                st.json(c.spec, expanded=False)
    with t4:
        st.markdown("#### Send events through the real pipeline")
        if ctx.gateway:
            generate_panel(ctx.gateway["url"], ctx.gateway.get("token"))
        else:
            st.caption("Start the gateway (`python gateway/server.py --sink external`) and the loader (`python tools/run_sink.py`), then enter its URL in the sidebar.")
        st.markdown("#### Or load the demo week straight into the warehouse")
        st.caption("A week of campaigns, offers, orders, loyalty and consent with realistic faults (a quota burst, schema drift, a sink outage, personal data in a free-text field). "
                   "It is simulated demonstration data. It does not go through Kafka.")
        c = st.columns(3)
        n = int(c[0].slider("Customers", 300, 4000, 1500, 100, key="seed_n"))
        faults = c[1].checkbox("Inject faults", value=True, key="seed_faults")
        sure = c[2].checkbox("Replace everything in this warehouse", key="seed_sure")
        b = st.columns(2)
        if b[0].button("Load the demo week", key="seed_go", disabled=not sure):
            with st.spinner("Simulating a week and loading it ..."):
                info = seed_warehouse(ctx.wh, customers=n, faults=faults)
            ctx.toast(True, f"Loaded {info['landed']:,} events for {info['customers']:,} customers ({info['rejected_429']} rejected by the quota, as it would in production).")
            ctx.invalidate()
            st.rerun()
        if b[1].button("Empty the warehouse", key="seed_reset", disabled=not sure):
            ctx.wh.ensure_schema()
            with ctx.wh.tx() as conn:
                reset_warehouse(conn)
            ctx.toast(True, "The warehouse is empty.")
            ctx.invalidate()
            st.rerun()
    with t5:
        st.graphviz_chart(DOT)
        st.caption("Solid arrows are data. Dashed arrows are approved actions. Nothing flows from an agent to the data without passing a person.")
