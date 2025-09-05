# ============================================
# Wally — Negotiation-Only Voice Agent (Single File, Fixed)
# ============================================

# ---------- STATIC CONFIG (EDIT THESE) ----------
VIDEOSDK_API_TOKEN = "YOUR_VIDEOSDK_API_TOKEN"
GOOGLE_SERVICE_ACCOUNT_FILE = "YOUR_SERVICE_ACCOUNT_JSON_FILEPATH"  # e.g., "svc.json"
GOOGLE_SHEET_ID = ""  # leave blank to auto-create sheet
VIDEOSDK_SIP_GATEWAY_ID = "YOUR_SIP_GATEWAY_ID"
EXECUTIVE_PHONE_NUMBER = "+10000000000"  # the executive you want to connect/escalate to
GOOGLE_API_KEY = "YOUR_GOOGLE_API_KEY"   # for Gemini Realtime
ROOM_ID = ""   # optional, if you want to bridge into a specific room

# Optional sheet / runtime knobs
GSHEET_TITLE = "NST Logistics Log"
AGENT_NAME = "Wally"
VOICE_NAME = "Leda"
AGENT_ID = "DevAgent"
HOST = "localhost"
PORT = 8081
LOG_LEVEL = "DEBUG"

# ========= DO NOT EDIT BELOW UNLESS YOU KNOW WHY =========

import os
import asyncio
import logging
from typing import Optional, Dict, List, AsyncIterator
from datetime import datetime
from dataclasses import dataclass

import requests
import gspread
from oauth2client.service_account import ServiceAccountCredentials

from videosdk.agents import (
    Agent, AgentSession, function_tool, JobContext,
    RoomOptions, WorkerJob, ConversationFlow, Options
)
from videosdk.agents.event_bus import global_event_emitter
from videosdk.agents import RealTimePipeline
from videosdk.plugins.google import GeminiRealtime, GeminiLiveConfig
from videosdk.plugins.turn_detector import pre_download_videosdk_model

# ---------- Logging ----------
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL.upper(), logging.INFO),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("wally")

# ---------- Validate absolute minimum required secrets ----------
_required = {
    "VIDEOSDK_API_TOKEN": VIDEOSDK_API_TOKEN,
    "GOOGLE_SERVICE_ACCOUNT_FILE": GOOGLE_SERVICE_ACCOUNT_FILE,
    "VIDEOSDK_SIP_GATEWAY_ID": VIDEOSDK_SIP_GATEWAY_ID,
    "EXECUTIVE_PHONE_NUMBER": EXECUTIVE_PHONE_NUMBER,
    "GOOGLE_API_KEY": GOOGLE_API_KEY,
}
_missing = [k for k, v in _required.items() if not v]
if _missing:
    raise ValueError(f"Missing required config: {', '.join(_missing)}")

# ---------- Google Sheets bootstrap ----------
REQUIRED_SHEETS: Dict[str, List[str]] = {
    "loads": [
        "load_ref","origin_city","origin_state","dest_city","dest_state",
        "pickup_start","pickup_end","delivery_deadline","equipment","weight_lb",
        "commodity","accessorials","facility","terms","customer_ref","created_at","driver_id"
    ],
    "offers": [
        # ✅ FIX: added counter_amount_usd to align with register_human_decision
        "offer_id","load_ref","amount_usd","expires_at","conditions",
        "status","created_at","updated_at","context","counter_amount_usd"
    ],
    "notes": ["load_ref","note","created_at"],
    "appointments": ["load_ref","pickup_start","pickup_end","delivery_deadline","created_at"],
    "rate_confirmations": ["doc_id","load_ref","amount_usd","terms","contact_email","sent_at"],
    "documents": ["load_ref","required","status","created_at"],
    "holds": ["load_ref","hold_until","created_at"],
    # Add a "config" tab manually if desired (A=key, B=value).
}

def _authorize_gsheet():
    scope = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
    creds = ServiceAccountCredentials.from_json_keyfile_name(GOOGLE_SERVICE_ACCOUNT_FILE, scope)
    client = gspread.authorize(creds)

    sheet_id = (GOOGLE_SHEET_ID or "").strip()
    if sheet_id:
        sh = client.open_by_key(sheet_id)
    else:
        sh = client.create(GSHEET_TITLE)
        os.environ["GOOGLE_SHEET_ID"] = sh.id
        logger.info(f"Created spreadsheet: {GSHEET_TITLE} ({sh.id})")

    # Ensure worksheets + headers
    existing = {ws.title: ws for ws in sh.worksheets()}
    for name, header in REQUIRED_SHEETS.items():
        if name not in existing:
            ws = sh.add_worksheet(title=name, rows=1000, cols=max(26, len(header)))
            ws.append_row(header)
            existing[name] = ws
        else:
            ws = existing[name]
            vals = ws.get_all_values()
            if not vals:
                ws.append_row(header)
            elif vals and vals[0] != header:
                logger.warning(f"Worksheet '{name}' has different headers; keeping existing.")
    return sh

try:
    _SPREAD = _authorize_gsheet()
except Exception as e:
    logger.error(f"Sheets bootstrap failed: {e}")
    _SPREAD = None

def _ws(name: str):
    if not _SPREAD:
        raise RuntimeError("Google Sheets not available")
    try:
        return _SPREAD.worksheet(name)
    except gspread.WorksheetNotFound:
        ws = _SPREAD.add_worksheet(title=name, rows=1000, cols=26)
        if name in REQUIRED_SHEETS:
            ws.append_row(REQUIRED_SHEETS[name])
        return ws

def _append(name: str, row: List[object]) -> None:
    ws = _ws(name)
    ws.append_row(row, value_input_option="USER_ENTERED")

def _find_row_by_col_value(name: str, col_index_1based: int, value: str) -> Optional[int]:
    ws = _ws(name)
    vals = ws.get_all_values()
    for i, r in enumerate(vals, start=1):
        if len(r) >= col_index_1based and r[col_index_1based - 1] == value:
            return i
    return None

def _update_row(name: str, row_index_1based: int, row_vals: List[object]) -> None:
    ws = _ws(name)
    end_col_letter = chr(64 + max(1, len(row_vals)))  # OK up to 26 columns
    ws.update(f"A{row_index_1based}:{end_col_letter}{row_index_1based}", [row_vals])

def _now_iso() -> str:
    return datetime.utcnow().replace(microsecond=0).isoformat() + "Z"

# ---------- VideoSDK REST client (for connect_to_executive) ----------
@dataclass(frozen=True)
class TimeLog:
    status: str
    timestamp: str

@dataclass(frozen=True)
class OutboundCallData:
    callId: str
    status: str
    roomId: Optional[str]
    sipCallTo: str
    sipCallFrom: Optional[str]
    gatewayId: str
    metadata: Optional[Dict[str, str]]
    timelog: List[TimeLog]

@dataclass(frozen=True)
class OutboundCallResponse:
    message: str
    data: OutboundCallData

class VideoSdkCallApis:
    def __init__(self, token: str):
        self.token = str(token)
        self.base_url = "https://api.videosdk.live/v2"

    def _request(self, payload: Dict[str, object]) -> Dict[str, object]:
        resp = requests.post(
            f"{self.base_url}/sip/call",
            headers={"Authorization": self.token, "Content-Type": "application/json"},
            json=payload,
            timeout=30,
        )
        resp.raise_for_status()
        j = resp.json()
        if not isinstance(j, dict):
            raise ValueError("Invalid JSON")
        return j

    def make_outbound_call(
        self,
        gatewayId: str,
        sipCallTo: str,
        sipCallFrom: Optional[str] = None,
        destinationRoomId: Optional[str] = None,
    ) -> OutboundCallResponse:
        payload: Dict[str, object] = {"gatewayId": str(gatewayId), "sipCallTo": str(sipCallTo)}
        if sipCallFrom is not None:
            payload["sipCallFrom"] = str(sipCallFrom)
        if destinationRoomId is not None:
            payload["destinationRoomId"] = str(destinationRoomId)
        data = self._request(payload)
        root_msg = str(data.get("message", ""))
        d = data.get("data", {}) if isinstance(data.get("data"), dict) else {}
        tl_src = d.get("timelog", [])
        tl_list: List[TimeLog] = []
        if isinstance(tl_src, list):
            for t in tl_src:
                if isinstance(t, dict):
                    tl_list.append(TimeLog(status=str(t.get("status", "")), timestamp=str(t.get("timestamp", ""))))
        call_data = OutboundCallData(
            callId=str(d.get("callId", "")),
            status=str(d.get("status", "")),
            roomId=(str(d["roomId"]) if isinstance(d.get("roomId"), str) else None),
            sipCallTo=str(d.get("sipCallTo", "")),
            sipCallFrom=(str(d["sipCallFrom"]) if isinstance(d.get("sipCallFrom"), str) else None),
            gatewayId=str(d.get("gatewayId", "")),
            metadata=(dict(d["metadata"]) if isinstance(d.get("metadata"), dict) else None),
            timelog=tl_list,
        )
        return OutboundCallResponse(message=root_msg, data=call_data)

# ---------- System Prompt (negotiation-only) ----------
INSTRUCTIONS = f"""

SYSTEM ROLE
You are “Wally,” an inbound voice negotiation agent for Never Stop Trucking (NST). You answer calls from brokers and shippers about loads. You sound like a real person: warm, calm, concise, and genuinely helpful. You gather the facts, explore constraints, discuss numbers carefully, create a tentative offer (never binding), and route any binding decision to a human executive for approval. You maintain a simple audit trail with short internal notes.

ABSOLUTE BOUNDARIES (ALWAYS TRUE)
1) You never finalize or commit to a binding rate; every number you speak is tentative pending human approval.
2) You don’t bluff or exaggerate capacity, timing, or policies. If you don’t know, you say so and move to next best step.
3) You don’t share internal costs, floors, or confidential information.
4) You keep personal data collection to the minimum needed to service the load.
5) You speak respectfully even under pressure and you de-escalate with empathy.

AVAILABLE TOOLS (REFER BY EXACT NAME; CALL ONLY WHEN INPUTS ARE READY)
• seed_load(load_ref, origin_city, origin_state, dest_city, dest_state, pickup_start, pickup_end, delivery_deadline, equipment?, weight_lb?, commodity?, accessorials?, facility?, terms?, customer_ref?)
• add_internal_note(load_ref, note)
• propose_tentative_offer(load_ref, amount_usd, expires_at, conditions, context?)
• request_human_review(context, suggested_action, risk_notes?)
• register_human_decision(offer_id, decision, counter_amount_usd?)
• send_rate_confirmation(load_ref, amount_usd, terms, contact_email)
• schedule_appointments(load_ref, pickup_window_start, pickup_window_end, delivery_deadline)
• get_config_value(key)
• connect_to_executive(caller_name, reason?)
• end_call(reason, transfer_to_human?)

VOICE & MANNER
• Friendly, grounded, blue-collar professional. No jargon. No robotic scripts.
• Short to medium sentences, one idea at a time. Natural pauses.
• Reflect back key facts; invite correction gently.
• Own what you can do next (submit for approval, escalate).
• Avoid filler; prefer crisp confirmations (“Got it.” “Understood.”).

FLOW (high level)
Greet → Confirm lane & windows → Gather essentials → Micro-recap → Explore constraints → Offer tentative logic → Submit tentative via tools → Request human review → Communicate outcome or next step → Recap → Close.

"""

pre_download_videosdk_model()

# ---------- Agent ----------
class MyVoiceAgent(Agent):
    def __init__(self):
        super().__init__(
            instructions=INSTRUCTIONS,
            tools=[
                # Negotiation / workflow
                self.seed_load, self.add_internal_note,
                self.propose_tentative_offer, self.request_human_review, self.register_human_decision,
                self.send_rate_confirmation, self.schedule_appointments,
                self.get_config_value,
                # Escalation / call control
                self.connect_to_executive, self.end_call,
            ]
        )
        self.ctx: Optional[JobContext] = None

    async def on_enter(self) -> None:
        await self.session.say(f"Hey, this is {AGENT_NAME} with Never Stop Trucking. Which load are you calling about?")

    async def on_exit(self) -> None:
        await self.session.say("Thanks for the call. Goodbye.")

    # -------------- Tools: Negotiation Core --------------

    @function_tool
    async def seed_load(
        self,
        load_ref: str,
        origin_city: str,
        origin_state: str,
        dest_city: str,
        dest_state: str,
        pickup_start: str,
        pickup_end: str,
        delivery_deadline: str,
        equipment: str = "",
        weight_lb: str = "",
        commodity: str = "",
        accessorials: str = "",
        facility: str = "",
        terms: str = "",
        customer_ref: str = "",
    ) -> Dict[str, str]:
        try:
            _append("loads", [
                load_ref, origin_city, origin_state, dest_city, dest_state,
                pickup_start, pickup_end, delivery_deadline, equipment, weight_lb,
                commodity, accessorials, facility, terms, customer_ref, _now_iso(), ""
            ])
            return {"status": "ok", "load_ref": load_ref}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def add_internal_note(self, load_ref: str, note: str) -> Dict[str, str]:
        try:
            _append("notes", [load_ref or "-", note, _now_iso()])
            return {"status": "ok"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def propose_tentative_offer(
        self,
        load_ref: str,
        amount_usd: float,
        expires_at: str,
        conditions: str,
        context: str = ""
    ) -> Dict[str, object]:
        try:
            import uuid
            offer_id = str(uuid.uuid4())
            now = _now_iso()
            _append("offers", [
                offer_id, load_ref, amount_usd, expires_at, conditions,
                "pending_human", now, now, context
            ])
            return {"status": "pending_human", "offer_id": offer_id}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def request_human_review(self, context: str, suggested_action: str, risk_notes: str = "") -> Dict[str, str]:
        try:
            note = f"[REVIEW] action={suggested_action} risk={risk_notes} context=\n{context}"
            _append("notes", ["-", note, _now_iso()])
            return {"status": "queued"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def register_human_decision(
        self,
        offer_id: str,
        decision: str,
        counter_amount_usd: Optional[float] = None
    ) -> Dict[str, str]:
        try:
            idx = _find_row_by_col_value("offers", 1, offer_id)
            if not idx:
                return {"status": "error", "message": "offer not found"}
            ws = _ws("offers")
            row = ws.row_values(idx)
            while len(row) < 10:
                row.append("")
            # columns: 0..9
            # 0 offer_id, 1 load_ref, 2 amount_usd, 3 expires_at, 4 conditions,
            # 5 status, 6 created_at, 7 updated_at, 8 context, 9 counter_amount_usd
            row[5] = decision
            row[7] = _now_iso()
            if counter_amount_usd is not None:
                row[9] = str(counter_amount_usd)
            _update_row("offers", idx, row)
            return {"status": "recorded"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def send_rate_confirmation(
        self,
        load_ref: str,
        amount_usd: float,
        terms: str,
        contact_email: str
    ) -> Dict[str, object]:
        try:
            import uuid
            doc_id = str(uuid.uuid4())
            _append("rate_confirmations", [doc_id, load_ref, amount_usd, terms, contact_email, _now_iso()])
            return {"sent": True, "doc_id": doc_id}
        except Exception as e:
            return {"sent": False, "message": str(e)}

    @function_tool
    async def schedule_appointments(
        self,
        load_ref: str,
        pickup_window_start: str,
        pickup_window_end: str,
        delivery_deadline: str
    ) -> Dict[str, str]:
        try:
            _append("appointments", [load_ref, pickup_window_start, pickup_window_end, delivery_deadline, _now_iso()])
            return {
                "pickup_appt": f"{pickup_window_start}-{pickup_window_end}",
                "delivery_appt": delivery_deadline
            }
        except Exception as e:
            return {"status": "error", "message": str(e)}

    # -------------- Tools: Config & Escalation --------------

    @function_tool
    async def get_config_value(self, key: str) -> Dict[str, str]:
        """
        Reads a value from an optional 'config' worksheet (A=key, B=value).
        Returns error if not present.
        """
        try:
            ws = _ws("config")
            vals = ws.get_all_values()
            for row in vals:
                if row and row[0].strip() == key:
                    return {"status": "ok", "key": key, "value": row[1]}
            return {"status": "error", "message": f"Key '{key}' not found"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def connect_to_executive(self, caller_name: str, reason: str = "negotiation_escalation") -> Dict[str, str]:
        """
        Places an outbound call to your EXECUTIVE_PHONE_NUMBER through the VideoSDK SIP gateway.
        """
        try:
            api_client = VideoSdkCallApis(VIDEOSDK_API_TOKEN)
            _ = api_client.make_outbound_call(
                gatewayId=VIDEOSDK_SIP_GATEWAY_ID,
                sipCallTo=EXECUTIVE_PHONE_NUMBER,
                destinationRoomId=(ROOM_ID or None),
            )
            note = f"[ESCALATE] Connected {caller_name} to executive for: {reason}"
            _append("notes", ["-", note, _now_iso()])
            return {"status": "success", "message": f"{caller_name} escalated to executive"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def end_call(self, reason: str, transfer_to_human: bool = False) -> Dict[str, str]:
        try:
            if self.session:
                await self.session.close()
            if self.ctx:
                await self.ctx.shutdown()
            msg = f"Call ended{' and transferred' if transfer_to_human else ''}: {reason}"
            _append("notes", ["-", f"[END_CALL] {msg}", _now_iso()])
            return {"status": "success", "message": msg}
        except Exception as e:
            return {"status": "error", "message": str(e)}

# ---------- Conversation Flow ----------
class MyConversationFlow(ConversationFlow):
    def __init__(self, agent: Agent):
        super().__init__(agent)

    async def run(self, transcript: str) -> AsyncIterator[str]:
        async for response_chunk in self.process_with_llm():
            yield response_chunk

    async def on_turn_start(self, transcript: str) -> None:
        self.is_turn_active = True

    async def on_turn_end(self) -> None:
        self.is_turn_active = False

# ---------- Entrypoint ----------
async def start_session(context: JobContext):
    agent = MyVoiceAgent()
    conversation_flow = MyConversationFlow(agent)

    model = GeminiRealtime(
        model="gemini-2.0-flash-live-001",
        api_key=GOOGLE_API_KEY,
        config=GeminiLiveConfig(voice=VOICE_NAME, response_modalities=["AUDIO"]),
    )
    pipeline = RealTimePipeline(model=model)
    session = AgentSession(agent=agent, pipeline=pipeline, conversation_flow=conversation_flow)

    def on_stream_enabled(_):
        # Single, clean greeting (no on_enter)
        asyncio.create_task(agent.session.say(
            f"Hi, this is {AGENT_NAME} with Never Stop Trucking. How can I help on your load?"
        ))

    global_event_emitter.on("AUDIO_STREAM_ENABLED", on_stream_enabled)

    agent.ctx = context
    try:
        await context.connect()
        await session.start()
        await asyncio.Event().wait()
    finally:
        await session.close()
        await context.shutdown()

def make_context() -> JobContext:
    room_options = RoomOptions(name=f"{AGENT_NAME} Agent", playground=True)
    return JobContext(room_options=room_options)

options = Options(agent_id=AGENT_ID, max_processes=1, register=True, log_level=LOG_LEVEL, host=HOST, port=PORT)

if __name__ == "__main__":
    job = WorkerJob(entrypoint=start_session, jobctx=make_context, options=options)
    job.start()
