# app/main.py
from fastapi import FastAPI, Request, Form, Query
from fastapi.responses import HTMLResponse, StreamingResponse, RedirectResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from sqlmodel import SQLModel, Session, create_engine, select
from typing import Dict, Any
from datetime import datetime, timedelta
import asyncio, json, uuid

from .models import Guest, Request as Req, Feedback, Staff, Reminder
from .nlu import parse as nlu_parse
from .reco import reco_recommend, ensure_offers_seed
from .i18n import t
from .translate_client import translate_text, ENABLE_TRANSLATE, OPERATING_LANG
from .kafka_bus import (
    publish as kafka_publish,
    init_consumer as kafka_init_consumer,
    init_producer as kafka_init_producer,
)

app = FastAPI(title="AI Smart Concierge (Replit Full Demo)")
app.mount("/static", StaticFiles(directory="app/static"), name="static")
templates = Jinja2Templates(directory="app/templates")

# --- DB setup ---
engine = create_engine("sqlite:///./concierge.db")
SQLModel.metadata.create_all(engine)

# Optional: patch existing SQLite if schema is older than code
def ensure_schema():
    from sqlalchemy import text
    with engine.begin() as conn:
        def add_col_if_missing(table: str, colname: str, coldef_sql: str):
            cols = [row[1] for row in conn.exec_driver_sql(f"PRAGMA table_info({table})").fetchall()]
            if colname not in cols:
                conn.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN {coldef_sql}")
        try:
            add_col_if_missing("reminder", "created_at", "created_at TIMESTAMP")
            add_col_if_missing("request",  "created_at", "created_at TIMESTAMP")
        except Exception:
            pass

# --- Simple SSE hub ---
SUBSCRIBERS = set()

async def sse_event_generator():
    queue = asyncio.Queue()
    SUBSCRIBERS.add(queue)
    try:
        while True:
            event = await queue.get()
            yield f"data: {json.dumps(event)}\n\n"
    finally:
        SUBSCRIBERS.remove(queue)

def broadcast(event: Dict[str, Any]):
    for q in list(SUBSCRIBERS):
        try:
            q.put_nowait(event)
        except Exception:
            pass

def compute_eta() -> int:
    # quick fake ETA: 5–11 minutes
    return (datetime.utcnow().minute % 7) + 5

# --- Offer catch-up store (for post-redirect) ---
LAST_OFFERS: Dict[str, Any] = {}

# --- Reminder scheduler ---
SCHEDULER_STARTED = False

async def reminder_scheduler():
    while True:
        try:
            with Session(engine) as s:
                now = datetime.utcnow()
                soon = now + timedelta(seconds=2)  # small tolerance
                rows = s.exec(
                    select(Reminder).where(Reminder.status.in_(("pending", "scheduled")))
                ).all()
                for rem in rows:
                    if rem.due_at <= soon:
                        rem.status = "sent"
                        s.add(rem)
                        s.commit()
                        broadcast({
                            "type": "reminder",
                            "payload": {"stayId": rem.stay_id, "message": rem.message}
                        })
        except Exception:
            pass
        await asyncio.sleep(1)

# --- Startup hook: start scheduler, init Kafka, seed staff & offers ---
@app.on_event("startup")
async def startup():
    global SCHEDULER_STARTED

    ensure_schema()

    if not SCHEDULER_STARTED:
        asyncio.create_task(reminder_scheduler())
        SCHEDULER_STARTED = True

    try:
        kafka_init_producer()
        kafka_init_consumer(lambda evt: broadcast(evt))
    except Exception:
        pass

    try:
        ensure_offers_seed()
    except Exception as e:
        print("offer seed skipped:", e)

    with Session(engine) as s:
        if not s.exec(select(Staff)).first():
            s.add(Staff(staff_id="hk-42", name="Kim", dept="housekeeping", available=True))
            s.add(Staff(staff_id="ops-1", name="Lee", dept="ops", available=True))
            s.add(Staff(staff_id="fnb-7", name="Pat", dept="fnb", available=True))
            s.commit()

# --- Routing helpers ---
def dept_for_intent(intent: str) -> str:
    if intent == "housekeeping_request":
        return "housekeeping"
    if intent == "room_service":
        return "fnb"
    return "ops"

def pick_staff_for_dept(dept: str) -> str:
    with Session(engine) as s:
        rows = s.exec(
            select(Staff)
            .where(Staff.dept == dept, Staff.available == True)
            .order_by(Staff.active_tasks.asc())
        ).all()
        if rows:
            return rows[0].staff_id
        any_staff = s.exec(
            select(Staff).where(Staff.available == True).order_by(Staff.active_tasks.asc())
        ).all()
        return any_staff[0].staff_id if any_staff else "ops-1"

def adjust_staff_load(staff_id: str, delta: int):
    with Session(engine) as s:
        st = s.exec(select(Staff).where(Staff.staff_id == staff_id)).first()
        if not st:
            return
        st.active_tasks = max(0, (st.active_tasks or 0) + delta)
        s.add(st); s.commit()
        broadcast({
            "type": "staff.updated",
            "payload": {"staffId": staff_id, "activeTasks": st.active_tasks}
        })

# --- Pages ---
@app.get("/", response_class=HTMLResponse)
def home():
    return RedirectResponse("/guest")

@app.get("/guest", response_class=HTMLResponse)
def guest_page(request: Request):
    return templates.TemplateResponse("guest.html", {"request": request})

@app.get("/staff", response_class=HTMLResponse)
def staff_page(request: Request):
    return templates.TemplateResponse("staff.html", {"request": request})

@app.get("/events")
async def events():
    return StreamingResponse(sse_event_generator(), media_type="text/event-stream")

# --- Staff roster APIs ---
@app.get("/api/staff")
def list_staff():
    with Session(engine) as s:
        rows = s.exec(select(Staff)).all()
        return [
            {
                "staffId": x.staff_id,
                "name": x.name,
                "dept": x.dept,
                "available": x.available,
                "activeTasks": x.active_tasks,
            }
            for x in rows
        ]

@app.post("/api/staff/{staff_id}/available")
def set_available(staff_id: str, available: bool = Form(...)):
    with Session(engine) as s:
        st = s.exec(select(Staff).where(Staff.staff_id == staff_id)).first()
        if not st:
            return JSONResponse({"error": "not found"}, status_code=404)
        st.available = available
        s.add(st); s.commit()
        broadcast({"type": "staff.updated", "payload": {"staffId": staff_id, "available": available}})
        return {"ok": True}

# --- Reminders ---
@app.post("/api/reminders")
def create_reminder(
    stay_id: str = Form(...),
    minutes_from_now: int = Form(...),
    text: str = Form(...)
):
    try:
        m = int(minutes_from_now)
    except Exception:
        return JSONResponse({"error": "minutes_from_now must be an integer"}, status_code=400)
    if m < 1:
        return JSONResponse({"error": "minutes_from_now must be >= 1"}, status_code=400)

    due = datetime.utcnow() + timedelta(minutes=m)
    with Session(engine) as s:
        r = Reminder(stay_id=stay_id, message=text, due_at=due, status="pending")
        s.add(r); s.commit()
    return RedirectResponse("/guest?reminder=1", status_code=303)

@app.get("/api/reminders")
def list_reminders():
    with Session(engine) as s:
        rows = s.exec(select(Reminder)).all()
        return [
            {
                "id": r.id,
                "stayId": r.stay_id,
                "message": r.message,
                "dueAtUtc": r.due_at.isoformat() if r.due_at else None,
                "status": r.status,
            }
            for r in rows
        ]

# --- Request capture ---
@app.post("/api/requests")
def create_request(
    stay_id: str = Form(...),
    name: str = Form("Guest"),
    language: str = Form("en"),
    persona: str = Form("family"),
    text: str = Form(...),
):
    with Session(engine) as s:
        guest = s.exec(select(Guest).where(Guest.stay_id == stay_id)).first()
        if not guest:
            guest = Guest(stay_id=stay_id, name=name, language=language, persona=persona)
            s.add(guest); s.commit()

        rid = str(uuid.uuid4())
        intent, entities, conf = nlu_parse(text, language)

        req = Req(
            request_id=rid, stay_id=stay_id, channel="web", text=text, lang=language,
            intent=intent, entities_json=json.dumps(entities), status="assigned",
        )

        dept = dept_for_intent(intent)
        req.assignee = pick_staff_for_dept(dept)
        adjust_staff_load(req.assignee, +1)
        req.eta_minutes = compute_eta()

        s.add(req); s.commit(); s.refresh(req)

        try:
            ops_text = translate_text(text, OPERATING_LANG)
        except Exception:
            ops_text = text

        broadcast({
            "type": "request.created",
            "payload": {
                "requestId": rid, "text": text, "intent": intent, "entities": entities,
                "opsText": ops_text, "etaMinutes": req.eta_minutes, "assignee": req.assignee,
                "stayId": stay_id, "localizedEta": t(language, "eta_msg", eta=req.eta_minutes),
            },
        })

        # Recommendation (and store for catch-up)
        offer = reco_recommend({"persona": persona, "language": language, "text": text, "hour": datetime.utcnow().hour})
        if offer:
            if ENABLE_TRANSLATE:
                try:
                    offer = dict(offer)
                    offer["title"] = translate_text(offer.get("title",""), language)
                    offer["subtitle"] = translate_text(offer.get("subtitle",""), language)
                except Exception:
                    pass

            payload = {
                "requestId": rid,
                "offer": offer,
                "localized": t(language, "offer_msg", title=offer.get("title","an offer")),
            }
            broadcast({"type":"offer.suggested","payload": payload})

            # store for guest catch-up after redirect
            LAST_OFFERS[rid] = payload

        try:
            kafka_publish("request.created", {"requestId": rid, "stayId": stay_id})
        except Exception:
            pass

    return RedirectResponse(f"/guest?created={rid}", status_code=303)

# --- lifecycle updates ---
@app.post("/api/requests/{request_id}/accept")
def accept_request(request_id: str):
    with Session(engine) as s:
        req = s.exec(select(Req).where(Req.request_id == request_id)).first()
        if not req:
            return JSONResponse({"error": "not found"}, status_code=404)
        req.status = "accepted"
        req.updated_at = datetime.utcnow()
        s.add(req); s.commit()
    broadcast({"type": "request.accepted", "payload": {"requestId": request_id}})
    try:
        kafka_publish("request.accepted", {"requestId": request_id})
    except Exception:
        pass
    return {"ok": True}

@app.post("/api/requests/{request_id}/complete")
def complete_request(request_id: str):
    with Session(engine) as s:
        req = s.exec(select(Req).where(Req.request_id == request_id)).first()
        if not req:
            return JSONResponse({"error": "not found"}, status_code=404)

        lang = req.lang or "en"
        assignee_id = req.assignee

        req.status = "completed"
        req.updated_at = datetime.utcnow()

        if assignee_id:
            st = s.exec(select(Staff).where(Staff.staff_id == assignee_id)).first()
            if st:
                st.active_tasks = max(0, (st.active_tasks or 0) - 1)
                s.add(st)

        s.add(req); s.commit()

    broadcast({"type": "request.completed", "payload": {"requestId": request_id}})
    try:
        msg = t(lang, "feedback_prompt")
    except Exception:
        msg = "How was the service?"
    broadcast({"type": "feedback.prompt", "payload": {"requestId": request_id, "message": msg}})
    if assignee_id:
        broadcast({"type": "staff.updated", "payload": {"staffId": assignee_id}})
    try:
        kafka_publish("request.completed", {"requestId": request_id})
    except Exception:
        pass
    return {"ok": True}

# --- feedback ---
@app.post("/api/feedback")
def feedback(request_id: str = Form(...), rating: int = Form(...), comment: str = Form("")):
    with Session(engine) as s:
        fb = Feedback(request_id=request_id, rating=rating, comment=comment)
        s.add(fb); s.commit()
    broadcast({"type": "feedback.received", "payload": {"requestId": request_id, "rating": rating}})
    if rating <= 3:
        broadcast({"type": "escalation", "payload": {"requestId": request_id, "reason": "Low satisfaction rating"}})
    try:
        kafka_publish("feedback.received", {"requestId": request_id, "rating": int(rating)})
    except Exception:
        pass
    return RedirectResponse("/guest?thanks=1", status_code=303)

# --- debug & health ---
@app.get("/debug/features")
def feature_flags():
    try:
        from .nlu import USING_BEDROCK
    except Exception:
        USING_BEDROCK = False

    try:
        from .kafka_bus import ENABLE_KAFKA, KAFKA_BOOTSTRAP
    except Exception:
        ENABLE_KAFKA, KAFKA_BOOTSTRAP = False, ""

    # NEW: Pinecone flags
    try:
        from .reco import ENABLE_PINECONE, PINECONE_INDEX, PINECONE_REGION
    except Exception:
        ENABLE_PINECONE, PINECONE_INDEX, PINECONE_REGION = False, "", ""

    return {
        "translate": {"enabled": bool(ENABLE_TRANSLATE), "operatingLang": OPERATING_LANG},
        "bedrock":   {"enabled": bool(USING_BEDROCK)},
        "kafka":     {"enabled": bool(ENABLE_KAFKA), "bootstrap": KAFKA_BOOTSTRAP},
        "pinecone":  {"enabled": bool(ENABLE_PINECONE), "index": PINECONE_INDEX, "region": PINECONE_REGION},  # <- NEW
    }


@app.get("/debug/nlu")
def debug_nlu(q: str, lang: str="en"):
    from .nlu import parse as nlu_parse, USING_BEDROCK, LAST_PROVIDER, LAST_RAW
    intent, entities, conf = nlu_parse(q, lang)
    return {
        "intent": intent, "entities": entities, "confidence": conf,
        "flags": {"USING_BEDROCK": USING_BEDROCK, "provider": LAST_PROVIDER},
        "raw": LAST_RAW,
    }

@app.get("/debug/reminders")
def debug_reminders():
    with Session(engine) as s:
        rows = s.exec(select(Reminder)).all()
        return [
            {"id": r.id, "stayId": r.stay_id, "message": r.message,
             "dueAtUtc": r.due_at.isoformat(), "status": r.status}
            for r in rows
        ]

@app.post("/debug/reminders/seed10s")
def debug_seed_reminder():
    due = datetime.utcnow() + timedelta(seconds=10)
    with Session(engine) as s:
        r = Reminder(stay_id="S123", message="(debug) fire in 10s", due_at=due, status="pending")
        s.add(r); s.commit()
    return {"ok": True}

@app.post("/debug/reminders/fire_now")
def debug_fire_due():
    with Session(engine) as s:
        now = datetime.utcnow()
        rows = s.exec(select(Reminder).where(Reminder.status=="pending", Reminder.due_at<=now)).all()
        fired = 0
        for rem in rows:
            rem.status = "sent"
            s.add(rem); s.commit()
            broadcast({"type": "reminder", "payload": {"stayId": rem.stay_id, "message": rem.message}})
            fired += 1
    return {"fired": fired}

@app.get("/debug/reco")
def debug_reco(persona: str="family", lang: str="en", hour: int = None, text: str = ""):
    ctx = {"persona": persona, "language": lang, "hour": hour, "text": text}
    return {"ctx": ctx, "offer": reco_recommend(ctx)}

@app.get("/api/requests")
def list_requests():
    with Session(engine) as s:
        rows = s.exec(select(Req).order_by(Req.created_at.desc())).all()
        return [
            {"requestId": r.request_id, "text": r.text, "intent": r.intent,
             "status": r.status, "etaMinutes": r.eta_minutes, "assignee": r.assignee}
            for r in rows
        ]

# --- NEW: catch-up endpoint for guest after redirect ---
@app.get("/api/offers")
def get_offer(requestId: str = Query(None)):
    return LAST_OFFERS.get(requestId) or {}

@app.get("/healthz")
def healthz():
    return {"ok": True}
