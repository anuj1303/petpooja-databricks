"""
Petpooja Profit Concierge — FastAPI backend.

Restaurant-owner profit-advisor over Petpooja POS data, with an agentic
multi-agent supervisor (the "Profit Concierge") that answers in Hinglish:
  • POS Analyst Agent     → analytics over orders / items / wastage / staff
  • Benchmark Agent       → cross-outlet comparison
  • Profit-Advisor Agent  → recommendations (LLM synthesis over the data)
  • Vernacular Agent      → Sarvam translation (Hindi / regional)
  • Action Agent          → writes action items to Lakebase
Powered by Databricks (Model Serving + SQL Warehouse + Lakebase + Sarvam).
"""
import os
import json
import logging
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from pathlib import Path

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("petpooja")

app = FastAPI(title="Petpooja Profit Concierge API", version="1.0.0")

# ---------------------------------------------------------------------------
# Config (env-driven)
# ---------------------------------------------------------------------------
CATALOG = os.environ.get("PP_CATALOG", "main")
SCHEMA = os.environ.get("PP_SCHEMA", "petpooja_pos")
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"  # noqa: E731

LLM_MODEL = os.environ.get("PP_LLM_MODEL", "databricks-claude-sonnet-4-6")
SARVAM_TRANSLATE = os.environ.get("PP_SARVAM_TRANSLATE", "sarvam-translate")

LAKEBASE_HOST = os.environ.get("LAKEBASE_HOST", "")
LAKEBASE_PORT = 5432
LAKEBASE_DB = os.environ.get("LAKEBASE_DB", "petpooja")

GST_RATE = 0.05

# ---------------------------------------------------------------------------
# Auth helpers (OAuth client-credentials in-app; profile/token locally)
# ---------------------------------------------------------------------------
_token_cache = {"token": None, "expires_at": 0}


def _get_workspace_host() -> str:
    host = os.environ.get("DATABRICKS_HOST", "")
    if not host:
        return ""
    if not host.startswith("http"):
        host = f"https://{host}"
    return host.rstrip("/")


def get_host():
    return _get_workspace_host()


async def _get_oauth_token() -> str:
    import time
    static_token = os.environ.get("DATABRICKS_TOKEN", "")
    if static_token:
        return static_token
    now = time.time()
    if _token_cache["token"] and _token_cache["expires_at"] > now + 60:
        return _token_cache["token"]
    host = _get_workspace_host()
    client_id = os.environ.get("DATABRICKS_CLIENT_ID", "")
    client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET", "")
    if not all([host, client_id, client_secret]):
        logger.warning("Missing Databricks creds host=%s id=%s secret=%s",
                       bool(host), bool(client_id), bool(client_secret))
        return ""
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(
                f"{host}/oidc/v1/token",
                data={"grant_type": "client_credentials", "client_id": client_id,
                      "client_secret": client_secret, "scope": "all-apis"},
                headers={"Content-Type": "application/x-www-form-urlencoded"})
            if resp.status_code != 200:
                logger.error("OAuth failed (%s): %s", resp.status_code, resp.text)
                return ""
            data = resp.json()
            _token_cache["token"] = data["access_token"]
            _token_cache["expires_at"] = now + data.get("expires_in", 3600)
            return _token_cache["token"]
    except Exception as exc:
        logger.error("OAuth exception: %s", exc)
        return ""


async def get_headers():
    token = await _get_oauth_token()
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


# ---------------------------------------------------------------------------
# SQL warehouse helpers
# ---------------------------------------------------------------------------
_http_db: Optional[httpx.AsyncClient] = None
_warehouse_id_cache = None


def _get_http_db() -> httpx.AsyncClient:
    global _http_db
    if _http_db is None:
        _http_db = httpx.AsyncClient(timeout=60.0,
            limits=httpx.Limits(max_keepalive_connections=20, max_connections=40, keepalive_expiry=120))
    return _http_db


async def get_warehouse_id() -> str:
    global _warehouse_id_cache
    if _warehouse_id_cache:
        return _warehouse_id_cache
    env_wh = os.environ.get("DATABRICKS_WAREHOUSE_ID")
    if env_wh:
        _warehouse_id_cache = env_wh
        return _warehouse_id_cache
    host = get_host()
    headers = await get_headers()
    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.get(f"{host}/api/2.0/sql/warehouses", headers=headers)
        whs = resp.json().get("warehouses", [])
        for wh in whs:
            if wh.get("state") == "RUNNING":
                _warehouse_id_cache = wh["id"]; return _warehouse_id_cache
        if whs:
            _warehouse_id_cache = whs[0]["id"]; return _warehouse_id_cache
    raise HTTPException(status_code=500, detail="No SQL warehouse available")


async def run_sql(query: str) -> list[dict]:
    host = get_host()
    if not host:
        raise HTTPException(status_code=500, detail="DATABRICKS_HOST not set")
    headers = await get_headers()
    payload = {"statement": query, "warehouse_id": await get_warehouse_id(),
               "wait_timeout": "30s", "on_wait_timeout": "CONTINUE"}
    client = _get_http_db()
    resp = await client.post(f"{host}/api/2.0/sql/statements", json=payload, headers=headers)
    if resp.status_code != 200:
        raise HTTPException(status_code=500, detail=f"SQL error: {resp.text}")
    data = resp.json()
    sid = data.get("statement_id"); status = data.get("status", {}).get("state")
    while status in ("PENDING", "RUNNING"):
        import asyncio
        await asyncio.sleep(0.25)
        data = (await client.get(f"{host}/api/2.0/sql/statements/{sid}", headers=headers)).json()
        status = data.get("status", {}).get("state")
    if status != "SUCCEEDED":
        raise HTTPException(status_code=500, detail=f"SQL failed: {data.get('status')}")
    cols = [c["name"] for c in (data.get("manifest", {}).get("schema", {}).get("columns") or [])]
    return [dict(zip(cols, row)) for row in data.get("result", {}).get("data_array", [])]


def _num(rows):
    """Coerce numeric-looking strings to numbers in SQL result rows."""
    out = []
    for r in rows:
        d = {}
        for k, v in r.items():
            if isinstance(v, str):
                try:
                    d[k] = int(v) if v.lstrip("-").isdigit() else float(v)
                except ValueError:
                    d[k] = v
            else:
                d[k] = v
        out.append(d)
    return out


def _where_outlet(outlet: Optional[str], alias: str = "o") -> str:
    if outlet and outlet != "all":
        safe = outlet.replace("'", "")
        return f" AND {alias}.outlet_id = '{safe}'"
    return ""


# ---------------------------------------------------------------------------
# Lakebase (action items written by the Action agent)
# ---------------------------------------------------------------------------
def _pg_connect(token: str):
    import psycopg2
    pg_user = os.environ.get("DATABRICKS_CLIENT_ID", "").strip()
    if not pg_user or not LAKEBASE_HOST:
        raise RuntimeError("Lakebase not configured")
    return psycopg2.connect(host=LAKEBASE_HOST, port=LAKEBASE_PORT, dbname=LAKEBASE_DB,
                            user=pg_user, password=token, sslmode="require", connect_timeout=15)


async def _run_db(sync_fn):
    import asyncio
    token = await _get_oauth_token()
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, lambda: sync_fn(token))


_CREATE_ACTIONS_SQL = """
CREATE TABLE IF NOT EXISTS petpooja_action_items (
    action_id   SERIAL PRIMARY KEY,
    outlet_id   TEXT,
    title       TEXT NOT NULL,
    detail      TEXT,
    source      TEXT DEFAULT 'concierge',
    status      TEXT DEFAULT 'open',
    created_at  TIMESTAMPTZ DEFAULT NOW()
)
"""


def _ensure_actions(token):
    conn = _pg_connect(token)
    try:
        with conn.cursor() as cur:
            cur.execute(_CREATE_ACTIONS_SQL)
        conn.commit()
    finally:
        conn.close()


@app.on_event("startup")
async def _startup():
    try:
        await _run_db(_ensure_actions)
        logger.info("Lakebase action-items table ready")
    except Exception as e:
        logger.warning("Lakebase init skipped: %s", e)


# ---------------------------------------------------------------------------
# POS analytics routes
# ---------------------------------------------------------------------------
@app.get("/api/health")
async def health():
    return {"status": "ok", "service": "petpooja-api"}


@app.get("/api/outlets")
async def outlets():
    return _num(await run_sql(
        f"SELECT outlet_id, outlet_name, city, area, outlet_type, seats FROM {T('outlets')} ORDER BY outlet_id"))


@app.get("/api/kpis")
async def kpis(outlet: Optional[str] = None):
    w = _where_outlet(outlet)
    rows = await run_sql(f"""
        SELECT ROUND(SUM(o.total_amount)) AS revenue,
               COUNT(*) AS orders,
               ROUND(AVG(o.total_amount)) AS avg_order_value,
               ROUND(SUM(o.food_cost)/NULLIF(SUM(o.gross),0)*100,1) AS food_cost_pct,
               ROUND(SUM(o.net_sales - o.food_cost)) AS gross_profit
        FROM {T('orders')} o WHERE 1=1 {w}""")
    wst = await run_sql(f"""SELECT ROUND(SUM(w.cost)) AS wastage_cost FROM {T('wastage')} w
        WHERE 1=1 {_where_outlet(outlet, 'w')}""")
    k = _num(rows)[0] if rows else {}
    k["wastage_cost"] = _num(wst)[0].get("wastage_cost", 0) if wst else 0
    return k


@app.get("/api/revenue-trend")
async def revenue_trend(outlet: Optional[str] = None):
    w = _where_outlet(outlet)
    return _num(await run_sql(f"""
        SELECT DATE_TRUNC('week', o.order_date)::date AS week,
               ROUND(SUM(o.total_amount)) AS revenue,
               ROUND(SUM(o.net_sales - o.food_cost)) AS gross_profit
        FROM {T('orders')} o WHERE 1=1 {w}
        GROUP BY 1 ORDER BY 1"""))


@app.get("/api/by-outlet")
async def by_outlet():
    return _num(await run_sql(f"""
        SELECT o.outlet_id, ou.outlet_name, ou.city,
               ROUND(SUM(o.total_amount)) AS revenue,
               ROUND(SUM(o.food_cost)/NULLIF(SUM(o.gross),0)*100,1) AS food_cost_pct,
               ROUND(SUM(o.net_sales - o.food_cost)) AS gross_profit,
               COUNT(*) AS orders
        FROM {T('orders')} o JOIN {T('outlets')} ou ON o.outlet_id = ou.outlet_id
        GROUP BY 1,2,3 ORDER BY revenue DESC"""))


@app.get("/api/channel-mix")
async def channel_mix(outlet: Optional[str] = None):
    w = _where_outlet(outlet)
    return _num(await run_sql(f"""
        SELECT o.order_type AS channel, COUNT(*) AS orders, ROUND(SUM(o.total_amount)) AS revenue
        FROM {T('orders')} o WHERE 1=1 {w} GROUP BY 1 ORDER BY revenue DESC"""))


@app.get("/api/payment-mix")
async def payment_mix(outlet: Optional[str] = None):
    w = _where_outlet(outlet)
    return _num(await run_sql(f"""
        SELECT o.payment_mode, COUNT(*) AS orders, ROUND(SUM(o.total_amount)) AS revenue
        FROM {T('orders')} o WHERE 1=1 {w} GROUP BY 1 ORDER BY revenue DESC"""))


@app.get("/api/peak-hours")
async def peak_hours(outlet: Optional[str] = None):
    w = _where_outlet(outlet)
    return _num(await run_sql(f"""
        SELECT o.hour, COUNT(*) AS orders, ROUND(SUM(o.total_amount)) AS revenue
        FROM {T('orders')} o WHERE 1=1 {w} GROUP BY 1 ORDER BY 1"""))


@app.get("/api/top-items")
async def top_items(outlet: Optional[str] = None, by: str = "profit", limit: int = 10):
    w = _where_outlet(outlet)
    order_col = "profit" if by == "profit" else "revenue"
    return _num(await run_sql(f"""
        SELECT m.item_name, m.category, m.is_veg,
               SUM(oi.qty) AS qty_sold,
               ROUND(SUM(oi.line_total)) AS revenue,
               ROUND(SUM(oi.line_total - oi.line_food_cost)) AS profit,
               ROUND(SUM(oi.line_food_cost)/NULLIF(SUM(oi.line_total),0)*100,1) AS food_cost_pct
        FROM {T('order_items')} oi
        JOIN {T('orders')} o ON oi.order_id = o.order_id
        JOIN {T('menu_items')} m ON oi.item_id = m.item_id
        WHERE 1=1 {w}
        GROUP BY 1,2,3 ORDER BY {order_col} DESC LIMIT {int(limit)}"""))


@app.get("/api/wastage")
async def wastage(outlet: Optional[str] = None):
    ww = _where_outlet(outlet, "w")
    return _num(await run_sql(f"""
        SELECT w.ingredient, ROUND(SUM(w.cost)) AS cost, ROUND(SUM(w.qty_kg),1) AS qty_kg
        FROM {T('wastage')} w WHERE 1=1 {ww} GROUP BY 1 ORDER BY cost DESC LIMIT 10"""))


@app.get("/api/pnl")
async def pnl(outlet: Optional[str] = None):
    w = _where_outlet(outlet)
    sales = _num(await run_sql(f"""
        SELECT ROUND(SUM(o.net_sales)) AS net_sales, ROUND(SUM(o.food_cost)) AS food_cost
        FROM {T('orders')} o WHERE 1=1 {w}"""))[0]
    waste = _num(await run_sql(f"""SELECT ROUND(SUM(w.cost)) AS wastage FROM {T('wastage')} w
        WHERE 1=1 {_where_outlet(outlet,'w')}"""))[0]
    staff = _num(await run_sql(f"""SELECT ROUND(SUM(s.monthly_salary)*6.2) AS staff_cost FROM {T('staff')} s
        WHERE 1=1 {_where_outlet(outlet,'s')}"""))[0]
    net_sales = sales.get("net_sales") or 0
    food_cost = sales.get("food_cost") or 0
    wastage_cost = waste.get("wastage") or 0
    staff_cost = staff.get("staff_cost") or 0
    gross_profit = net_sales - food_cost
    operating = gross_profit - wastage_cost - staff_cost
    return {"net_sales": net_sales, "food_cost": food_cost, "wastage_cost": wastage_cost,
            "staff_cost": staff_cost, "gross_profit": gross_profit, "operating_profit": operating}


# ---------------------------------------------------------------------------
# Profit Concierge — agentic multi-agent supervisor (Hinglish)
# ---------------------------------------------------------------------------
AGENT_TOOLS = [
    {"type": "function", "function": {
        "name": "pos_analytics",
        "description": "Pull Petpooja POS analytics. metric in {kpis, by_outlet, top_items_profit, worst_items_margin, channel_mix, payment_mix, peak_hours, wastage, pnl}. Optional outlet_id (OUT01..OUT04) to filter; omit for whole group.",
        "parameters": {"type": "object", "properties": {
            "metric": {"type": "string"},
            "outlet_id": {"type": "string", "description": "OUT01..OUT04 or omit for all outlets"}},
            "required": ["metric"]}}},
    {"type": "function", "function": {
        "name": "translate",
        "description": "Translate text into an Indian language via Sarvam. language e.g. 'Hindi','Tamil','Gujarati'. Use to reply in the owner's language when they write in a non-English Indic language.",
        "parameters": {"type": "object", "properties": {
            "text": {"type": "string"}, "language": {"type": "string"}}, "required": ["text", "language"]}}},
    {"type": "function", "function": {
        "name": "log_action_item",
        "description": "Save a follow-up action item for the owner (e.g. 'Review portion sizes at Pune outlet'). Use when the owner agrees to act on a recommendation.",
        "parameters": {"type": "object", "properties": {
            "title": {"type": "string"}, "detail": {"type": "string"},
            "outlet_id": {"type": "string"}}, "required": ["title"]}}},
]

AGENT_SYSTEM_PROMPT = """You are the Petpooja Profit Concierge — the supervisor of a team of AI agents that help a restaurant OWNER grow profit. You run on Databricks. The owner runs the "Spice Garden" group: OUT01 Bandra/Mumbai (Fine Dine), OUT02 Koregaon Park/Pune (QSR), OUT03 Indiranagar/Bengaluru (Fine Dine), OUT04 Satellite/Ahmedabad (Cloud Kitchen).

You orchestrate sub-agents via tools:
- POS Analyst (pos_analytics): real numbers from the POS — sales, food-cost %, item profitability, wastage, peak hours, channel/payment mix, P&L. You may call it several times (e.g. once per outlet, or kpis then by_outlet).
- Profit-Advisor: YOU synthesise the numbers into 1-3 concrete, money-specific actions (portion control, menu engineering, channel/pricing, staffing to peak hours, wastage).
- Vernacular Agent (translate): reply in the owner's language.
- Action Agent (log_action_item): save a follow-up the owner agrees to.

STYLE — this is the important part:
- Talk like a sharp, friendly Indian restaurant consultant in **Hinglish** (natural Hindi-English mix), unless the owner clearly writes in pure English (then English) or another Indian language (use translate).
- Be specific with INR (use the rupee sign) and %. Always ground claims in pos_analytics — never invent numbers.
- Keep it short: 3-5 sentences. Use **bold** for the key number/action. Lead with the insight, then the action.
- Never mention SQL, tables, or column names. You're a profit coach, not a tech tool."""


async def _agent_llm(messages, with_tools=True):
    host = get_host()
    headers = await get_headers()
    payload = {"messages": messages, "max_tokens": 800, "temperature": 0.4}
    if with_tools:
        payload["tools"] = AGENT_TOOLS
        payload["tool_choice"] = "auto"
    async with httpx.AsyncClient(timeout=60.0) as client:
        resp = await client.post(f"{host}/serving-endpoints/{LLM_MODEL}/invocations",
                                 json=payload, headers=headers)
        resp.raise_for_status()
        return resp.json()["choices"][0]["message"]


_METRIC_SQL = {
    "kpis": lambda w: f"""SELECT ROUND(SUM(o.total_amount)) revenue, COUNT(*) orders,
        ROUND(AVG(o.total_amount)) avg_order_value,
        ROUND(SUM(o.food_cost)/NULLIF(SUM(o.gross),0)*100,1) food_cost_pct,
        ROUND(SUM(o.net_sales-o.food_cost)) gross_profit
        FROM {T('orders')} o WHERE 1=1 {w}""",
    "by_outlet": lambda w: f"""SELECT o.outlet_id, ou.city,
        ROUND(SUM(o.total_amount)) revenue,
        ROUND(SUM(o.food_cost)/NULLIF(SUM(o.gross),0)*100,1) food_cost_pct,
        ROUND(SUM(o.net_sales-o.food_cost)) gross_profit, COUNT(*) orders
        FROM {T('orders')} o JOIN {T('outlets')} ou ON o.outlet_id=ou.outlet_id
        GROUP BY 1,2 ORDER BY revenue DESC""",
    "top_items_profit": lambda w: f"""SELECT m.item_name, SUM(oi.qty) qty,
        ROUND(SUM(oi.line_total-oi.line_food_cost)) profit
        FROM {T('order_items')} oi JOIN {T('orders')} o ON oi.order_id=o.order_id
        JOIN {T('menu_items')} m ON oi.item_id=m.item_id WHERE 1=1 {w}
        GROUP BY 1 ORDER BY profit DESC LIMIT 8""",
    "worst_items_margin": lambda w: f"""SELECT m.item_name,
        ROUND(SUM(oi.line_food_cost)/NULLIF(SUM(oi.line_total),0)*100,1) food_cost_pct,
        SUM(oi.qty) qty FROM {T('order_items')} oi JOIN {T('orders')} o ON oi.order_id=o.order_id
        JOIN {T('menu_items')} m ON oi.item_id=m.item_id WHERE 1=1 {w}
        GROUP BY 1 HAVING SUM(oi.qty)>200 ORDER BY food_cost_pct DESC LIMIT 8""",
    "channel_mix": lambda w: f"""SELECT o.order_type channel, COUNT(*) orders,
        ROUND(SUM(o.total_amount)) revenue FROM {T('orders')} o WHERE 1=1 {w}
        GROUP BY 1 ORDER BY revenue DESC""",
    "payment_mix": lambda w: f"""SELECT o.payment_mode, COUNT(*) orders FROM {T('orders')} o
        WHERE 1=1 {w} GROUP BY 1 ORDER BY orders DESC""",
    "peak_hours": lambda w: f"""SELECT o.hour, COUNT(*) orders FROM {T('orders')} o WHERE 1=1 {w}
        GROUP BY 1 ORDER BY orders DESC LIMIT 6""",
    "wastage": lambda w: f"""SELECT w.ingredient, ROUND(SUM(w.cost)) cost FROM {T('wastage')} w
        WHERE 1=1 {w.replace('o.','w.')} GROUP BY 1 ORDER BY cost DESC LIMIT 8""",
    "pnl": lambda w: f"""SELECT ROUND(SUM(o.net_sales)) net_sales, ROUND(SUM(o.food_cost)) food_cost,
        ROUND(SUM(o.net_sales-o.food_cost)) gross_profit FROM {T('orders')} o WHERE 1=1 {w}""",
}


async def _tool_pos(args) -> str:
    metric = (args.get("metric") or "kpis").strip()
    outlet = args.get("outlet_id")
    w = _where_outlet(outlet)
    fn = _METRIC_SQL.get(metric) or _METRIC_SQL["kpis"]
    try:
        rows = _num(await run_sql(fn(w)))
        return json.dumps({"metric": metric, "outlet": outlet or "all", "data": rows[:12]}, default=str)
    except Exception as e:
        return f"analytics error: {e}"


async def _tool_translate(args) -> str:
    host = get_host(); headers = await get_headers()
    payload = {"messages": [
        {"role": "system", "content": f"Translate the text below to {args.get('language','Hindi')}."},
        {"role": "user", "content": args.get("text", "")}], "max_tokens": 800, "temperature": 0.1}
    try:
        async with httpx.AsyncClient(timeout=90.0) as client:
            resp = await client.post(f"{host}/serving-endpoints/{SARVAM_TRANSLATE}/invocations",
                                     json=payload, headers=headers)
            resp.raise_for_status()
            data = resp.json()
            if isinstance(data, list):
                data = data[0]
            return data["choices"][0]["message"]["content"]
    except Exception as e:
        return f"[translation unavailable: {e}]"


async def _tool_log_action(args) -> str:
    def _ins(token):
        conn = _pg_connect(token)
        try:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO petpooja_action_items (outlet_id,title,detail) VALUES (%s,%s,%s)",
                            (args.get("outlet_id"), args.get("title", "")[:300], args.get("detail", "")[:1000]))
            conn.commit()
        finally:
            conn.close()
        return "saved"
    try:
        await _run_db(_ins)
        return "Action item saved to the owner's follow-up list."
    except Exception as e:
        return f"could not save action: {e}"


_AGENT_LABELS = {"pos_analytics": "POS Analyst", "translate": "Vernacular Agent (Sarvam)",
                 "log_action_item": "Action Agent"}


class AgentChatRequest(BaseModel):
    message: str
    history: Optional[list] = None
    outlet: Optional[str] = None


@app.post("/api/agent/chat")
async def agent_chat(req: AgentChatRequest):
    ctx = ""
    if req.outlet and req.outlet != "all":
        ctx = f"\n(The owner is currently viewing outlet {req.outlet}. Default to this outlet unless they ask about the whole group.)"
    messages = [{"role": "system", "content": AGENT_SYSTEM_PROMPT + ctx}]
    for h in (req.history or [])[-6:]:
        if h.get("role") in ("user", "assistant") and h.get("content"):
            messages.append({"role": h["role"], "content": h["content"]})
    messages.append({"role": "user", "content": req.message})

    trace = []
    try:
        for _ in range(6):
            msg = await _agent_llm(messages, with_tools=True)
            tcs = msg.get("tool_calls") or []
            if not tcs:
                return {"reply": (msg.get("content") or "").strip(), "trace": trace}
            messages.append(msg)
            for tc in tcs:
                fn = tc["function"]["name"]
                try:
                    a = json.loads(tc["function"].get("arguments") or "{}")
                except Exception:
                    a = {}
                if fn == "pos_analytics":
                    result = await _tool_pos(a)
                elif fn == "translate":
                    result = await _tool_translate(a)
                elif fn == "log_action_item":
                    result = await _tool_log_action(a)
                else:
                    result = "unknown tool"
                trace.append({"agent": _AGENT_LABELS.get(fn, fn), "tool": fn,
                              "input": a, "summary": (result[:200] if isinstance(result, str) else str(result)[:200])})
                messages.append({"role": "tool", "tool_call_id": tc.get("id"),
                                 "content": result if isinstance(result, str) else json.dumps(result)})
        final = await _agent_llm(messages, with_tools=False)
        return {"reply": (final.get("content") or "").strip(), "trace": trace}
    except Exception as e:
        logger.error("agent_chat failed: %s", e)
        return {"reply": "Sorry, the concierge had trouble just now. Please try again.", "trace": trace, "error": str(e)}


@app.get("/api/action-items")
async def action_items():
    def _q(token):
        conn = _pg_connect(token)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT action_id, outlet_id, title, detail, status, created_at "
                            "FROM petpooja_action_items ORDER BY created_at DESC LIMIT 50")
                cols = [c[0] for c in cur.description]
                return [dict(zip(cols, r)) for r in cur.fetchall()]
        finally:
            conn.close()
    try:
        rows = await _run_db(_q)
        for r in rows:
            if r.get("created_at"):
                r["created_at"] = r["created_at"].isoformat()
        return rows
    except Exception as e:
        return {"items": [], "error": str(e)}


# ---------------------------------------------------------------------------
# Static file serving (React build)
# ---------------------------------------------------------------------------
_static_dir = Path(__file__).parent / "static"
if _static_dir.exists():
    app.mount("/assets", StaticFiles(directory=str(_static_dir / "assets")), name="assets")

    @app.get("/{full_path:path}")
    async def serve_spa(full_path: str):
        index = _static_dir / "index.html"
        if index.exists():
            return FileResponse(str(index))
        return {"error": "Frontend not built"}
