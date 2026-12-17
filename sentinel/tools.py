"""Copilot tool layer. The model calls these typed APIs - never raw SQL.

Safety by design: the copilot can PROPOSE fixes and PREVIEW audiences, but approving a fix,
exporting an audience and erasing a user are human actions in the UI.
"""
from __future__ import annotations

import json
from typing import Any

import numpy as np
import pandas as pd

from . import discover, governance
from .lineage import impact_for_event_types, impact_for_field
from .loss import business_impact, propose_loss_fix, waterfall
from .schema import propose_fix


def jsonable(o: Any) -> Any:
    if isinstance(o, pd.DataFrame):
        return jsonable(o.to_dict("records"))
    if isinstance(o, dict):
        return {str(k): jsonable(v) for k, v in o.items()}
    if isinstance(o, (list, tuple, set, frozenset)):
        return [jsonable(v) for v in o]
    if isinstance(o, (pd.Timestamp, np.datetime64)):
        return str(pd.Timestamp(o))
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return None if np.isnan(o) else float(o)
    if o is pd.NaT:
        return None
    return o


def get_trust_scores(store, source: str | None = None) -> dict:
    t = store.trust
    return jsonable({source: t[source]} if source and source in t else t)


def get_loss_report(store, source: str | None = None) -> dict:
    inc = [i for i in store.incidents if not source or source in i["sources"]]
    return jsonable(dict(
        incidents=[{k: v for k, v in i.items()} for i in inc],
        proposed_fixes=[propose_loss_fix(store, i["incident_id"]) for i in inc],
        waterfall=waterfall(store.ledger, source),
        business_impact=business_impact(store)))


def get_capacity_report(store, source: str | None = None) -> dict:
    cap = store.capacity
    cap = cap[cap.source == source] if source else cap
    al = [a for a in store.alerts if not source or a["source"] == source]
    return jsonable(dict(capacity=cap, alerts=al))


def get_drift_report(store) -> dict:
    d = store.drift
    fixes = [propose_fix(store, x) for x in d.drift_id] if len(d) else []
    return jsonable(dict(drift=d, proposed_fixes=fixes, schema_versions=store.registry.history()))


def trace_impact(store, kind: str, name: str) -> dict:
    if kind == "field":
        return jsonable(dict(kind=kind, name=name, impact=impact_for_field(name)))
    if kind == "event_type":
        return jsonable(dict(kind=kind, name=name, impact=impact_for_event_types([name])))
    return dict(error="kind must be 'field' or 'event_type'")


def may_i_use(store, dataset: str, purpose: str, region: str) -> dict:
    return jsonable(governance.may_i_use(store, dataset, purpose, region))


def run_dsar_access(store, user_id: str) -> dict:
    r = governance.run_dsar(store, user_id, "access")
    if "export" in r:
        ev = r["export"]["events"]
        r["export"] = dict(profile=r["export"]["profile"], event_count=len(ev), sample_events=ev[:3])
    return jsonable(r)


def get_funnel(store, source: str | None = None) -> dict:
    return jsonable(dict(funnel=discover.funnel(store.gold, source), distortion=discover.funnel_distortion(store)))


def preview_audience(store, recipe: str, purpose: str = "marketing_email", region: str = "ALL") -> dict:
    feats = discover.user_features(store)
    try:
        seg = discover.build_segment(feats, recipe)
    except KeyError as e:
        return dict(error=str(e))
    res = discover.export_audience(store, seg.user_id, discover.RECIPES[recipe]["label"], purpose, region, dry_run=True)
    res.pop("export_df", None)
    res["rule"] = discover.RECIPES[recipe]["rule"]
    return jsonable(res)


TOOL_FUNCS = {f.__name__: f for f in (get_trust_scores, get_loss_report, get_capacity_report, get_drift_report, trace_impact, may_i_use,
                                      run_dsar_access, get_funnel, preview_audience)}

_S = lambda desc: {"type": "string", "description": desc}
TOOL_SPECS = [
    dict(name="get_trust_scores", description="Trust Score (0-100, GREEN/AMBER/RED) per source with components, metrics and open issues.",
         input_schema=dict(type="object", properties=dict(source=_S("web | mobile_app | kiosk (optional)")))),
    dict(name="get_loss_report", description="Detected event-loss incidents: where in the pipeline (stage transition), when, how many events, "
         "attributed cause with evidence + confidence (for rate limits: configured quota vs peak demand), recommended action, "
         "proposed replay/escalation fixes (need human approval), downstream impact, loss waterfall and business impact.",
         input_schema=dict(type="object", properties=dict(source=_S("optional source filter")))),
    dict(name="get_capacity_report", description="API gateway quota headroom per source (limit vs peak demand per minute), "
         "how early saturation warnings appeared before the first rejected event, recommended quota, and proactive alerts.",
         input_schema=dict(type="object", properties=dict(source=_S("optional source filter")))),
    dict(name="get_drift_report", description="Schema drift classified (TYPE_CHANGE, ENUM_VIOLATION, MISSING_REQUIRED, NEW_FIELD) with volumes, "
         "plus proposed fixes (require human approval) and schema versions.", input_schema=dict(type="object", properties={})),
    dict(name="trace_impact", description="Downstream tables/models/dashboards/audiences affected by a field or an event type.",
         input_schema=dict(type="object", properties=dict(kind=_S("field | event_type"), name=_S("e.g. cart_value or add_to_cart")),
                           required=["kind", "name"])),
    dict(name="may_i_use", description="Policy decision for using a dataset for a purpose in a region. Returns ALLOW / ALLOW_CONSENTED_ONLY / DENY with rule IDs and counts.",
         input_schema=dict(type="object", properties=dict(dataset=_S("raw | bronze | gold"), purpose=_S("analytics | marketing_email | ad_targeting"),
                                                         region=_S("US | CA")), required=["dataset", "purpose", "region"])),
    dict(name="run_dsar_access", description="Data-subject ACCESS request: locate a user's data across layers and return a summary. Erasure is not available to the copilot.",
         input_schema=dict(type="object", properties=dict(user_id=_S("e.g. u00042")), required=["user_id"])),
    dict(name="get_funnel", description="Session funnel (menu_view -> add_to_cart -> checkout_start -> order_complete) and how data loss distorts measured conversion.",
         input_schema=dict(type="object", properties=dict(source=_S("optional source filter")))),
    dict(name="preview_audience", description="Dry-run an audience: size, consent exclusions by rule, and whether the trust gate would block export.",
         input_schema=dict(type="object", properties=dict(recipe=_S("lapsed_breakfast | high_value | cart_abandoners"),
                                                         purpose=_S("analytics | marketing_email | ad_targeting"),
                                                         region=_S("US | CA | ALL")), required=["recipe"])),
]


def run_tool(store, name: str, args: dict) -> dict:
    fn = TOOL_FUNCS.get(name)
    if fn is None:
        return dict(error=f"unknown tool {name}")
    try:
        return fn(store, **(args or {}))
    except Exception as e:  # surface errors to the model instead of crashing the chat
        return dict(error=f"{type(e).__name__}: {e}")


def compact(result: dict, limit: int = 15000) -> str:
    s = json.dumps(result, default=str)
    return s if len(s) <= limit else s[:limit] + "...[truncated]"
