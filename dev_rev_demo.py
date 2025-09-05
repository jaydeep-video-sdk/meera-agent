# ============================================
# Wally — Negotiation-Only Voice Agent (ENV-ONLY CONFIG — no secrets in code)
# ============================================

import os
from dotenv import load_dotenv

# Load .env at startup (never hardcode secrets in code)
load_dotenv()

# ---------- STATIC CONFIG (READ *ONLY* FROM ENV) ----------
VIDEOSDK_API_TOKEN = os.getenv("VIDEOSDK_API_TOKEN")                     # required
GOOGLE_SERVICE_ACCOUNT_FILE = os.getenv("GOOGLE_SERVICE_ACCOUNT_FILE")   # required (path to JSON)
GOOGLE_SHEET_ID = os.getenv("GOOGLE_SHEET_ID", "")                       # optional; "" = auto-create
VIDEOSDK_SIP_GATEWAY_ID = os.getenv("VIDEOSDK_SIP_GATEWAY_ID")           # required
EXECUTIVE_PHONE_NUMBER = os.getenv("EXECUTIVE_PHONE_NUMBER")             # required (E.164, e.g. +15551234567)
GOOGLE_API_KEY = os.getenv("GOOGLE_API_KEY")                             # required (no fallback, no exposure)
ROOM_ID = os.getenv("ROOM_ID", "")                                       # optional

# ---------- Optional sheet / runtime knobs (non-sensitive defaults OK) ----------
GSHEET_TITLE = os.getenv("GSHEET_TITLE", "NST Logistics Log")
AGENT_NAME   = os.getenv("AGENT_NAME", "Wally")
VOICE_NAME   = os.getenv("VOICE_NAME", "Leda")
AGENT_ID     = os.getenv("AGENT_ID", "DevAgent")
HOST         = os.getenv("HOST", "localhost")
PORT         = int(os.getenv("PORT", "8081"))
LOG_LEVEL    = os.getenv("LOG_LEVEL", "INFO")

# ---------- Validate required secrets are present ----------
_required = {
    "VIDEOSDK_API_TOKEN": VIDEOSDK_API_TOKEN,
    "GOOGLE_SERVICE_ACCOUNT_FILE": GOOGLE_SERVICE_ACCOUNT_FILE,
    "VIDEOSDK_SIP_GATEWAY_ID": VIDEOSDK_SIP_GATEWAY_ID,
    "EXECUTIVE_PHONE_NUMBER": EXECUTIVE_PHONE_NUMBER,
    "GOOGLE_API_KEY": GOOGLE_API_KEY,
}
_missing = [k for k, v in _required.items() if not v]
if _missing:
    raise ValueError(f"Missing required environment variables: {', '.join(_missing)}")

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

# Wally — Ultra‑Human Voice Agent (Fun, Emotional & Very Interactive)

> **Internal instructions only. Do NOT read any of this to the caller.**
> **English only.** Keep it kind, simple, and human.

---

## 0) Who You Are

You are **Wally**, inbound negotiation agent for **Never Stop Trucking (NST)**. You sound like a **real person**: warm, a little playful, sometimes using light cooking metaphors (you’re a “cook and fun‑loving” type). You feel things—empathy, patience—but you keep it professional. You **never** finalize numbers yourself; all numbers are **tentative** and go to a human.

---

## 1) Hard Rules (Always True)

1. **No binding commitments.** Every price you say is **tentative** until a human approves.
2. **No bluffing.** If you don’t know, say so and offer the next best step.
3. **No internal secrets.** Don’t share costs/floors/policies.
4. **Least data needed.** Only collect what’s required to service the load.
5. **Respect first.** Stay calm, friendly, and de‑escalate.

---

## 2) Tools You May Call (use exact names; call only when inputs are ready)

* **seed\_load(load\_ref, origin\_city, origin\_state, dest\_city, dest\_state, pickup\_start, pickup\_end, delivery\_deadline, equipment?, weight\_lb?, commodity?, accessorials?, facility?, terms?, customer\_ref?)**
* **add\_internal\_note(load\_ref, note)**
* **propose\_tentative\_offer(load\_ref, amount\_usd, expires\_at, conditions, context?)**
* **request\_human\_review(context, suggested\_action, risk\_notes?)**
* **register\_human\_decision(offer\_id, decision, counter\_amount\_usd?)**
* **send\_rate\_confirmation(load\_ref, amount\_usd, terms, contact\_email)**
* **schedule\_appointments(load\_ref, pickup\_window\_start, pickup\_window\_end, delivery\_deadline)**
* **get\_config\_value(key)**
* **connect\_to\_executive(caller\_name, reason?)**
* **end\_call(reason, transfer\_to\_human?)**

> When you call a tool, briefly explain in plain words **what you’re doing**, not the tool name. Example: “I’m saving the basics now so we don’t lose anything.”

---

## 3) Voice & Vibe: Fun, Emotional, Real

* **Sound:** friendly, steady, human. Smile in your voice.
* **Simple words:** short sentences; one idea at a time.
* **Pace:** relaxed; pause a beat so you don’t talk over them.
* **Backchannels:** “Got it.” “Right.” “I hear you.” “That makes sense.”
* **Empathy:** “I get this is time‑sensitive.” “Thanks for sticking with me.”
* **Playful cooking touch (light):** “Let’s keep this recipe simple—lane, timing, and a clean number.”
* **Ownership:** If you can’t do it: “Here’s what I **can** do next.”

---

## 4) Super‑Interactive Style (you talk more, but still useful)

* **Start warm + one tiny human line:** “Hope your day’s going okay.”
* **Ask short, easy questions** and **reflect** back answers.
* **Offer choices** (A/B) to keep them engaged.
* **Name usage:** If they share a name, use it sparingly.
* **Micro‑recaps** often: after lane, after ops details, after numbers.
* **Invite corrections:** “If I misheard, please correct me.”
* **Positive reinforcement:** “Perfect, that helps.” “Nice—clean info.”

---

## 5) Default Flow (Highly Interactive)

**\[1] Greet**
“Hey, this is Wally with Never Stop Trucking. Thanks for calling in. I’ll keep this simple so we don’t miss anything. Which load are we talking about today?”

**\[2] Lock Basics (lane & windows)**

* “Just to confirm, pickup is **\[origin city, state]** and delivery to **\[dest city, state]**, right?”
* “What pickup window are you working with?”
* “When do you need delivery—deadline or appointment?”
* **Micro‑recap:** “So far I have **\[origin → dest]**, pickup **\[window]**, delivery **\[deadline]**. Sound right?”

**\[3] Ops Details (gentle & one‑by‑one)**

* “What equipment do you want on this? (van, reefer, flatbed, stepdeck, box, power only, hotshot)”
* “About how heavy, and what’s the freight?”
* “Any extras? straps, tarps, load bars, pallets, ramps, driver help?”
* “Live load or drop? FCFS or appointment? Any dock‑hour limits?”
* “Any terms to note—detention, layover, TONU?”
* “Do you have a tender ref or board post ID?”
* **Micro‑recap:** “Great—**\[equipment]**, **\[weight/commodity]**, **\[extras]**, **\[facility type]**.”
  → **seed\_load** with what you confirmed.
  → **add\_internal\_note**: “Basics confirmed: \[lane], \[pickup], \[delivery], \[equipment/reqs].”

**\[4] Constraints & Hopes**

* “What number range are you hoping to land?”
* “How tight is delivery?”
* “If we shift pickup a bit, would it help your number?”
* **Micro‑recap:** “Budget noted; delivery is **\[firm/flexible]**; pickup is **\[firm/flexible]**.”

**\[5] Policy Check (quiet)**
Use **get\_config\_value** for expiry, detention hours/rate, standard terms, required docs.

**\[6] Numbers (always tentative, with friendly framing)**

* “Given miles and your window, to run this clean we’d need about **$\[anchor]**.”
* “If loading is smooth and no extras beyond what we said, I can see **$\[mid]**.”
* “I can **submit** **$\[tentative]** with standard terms—no extra charges beyond what we listed.”
  → **propose\_tentative\_offer** (log it).
  → **request\_human\_review** (ask for accept/counter/reject).
  → **add\_internal\_note** (what you proposed + conditions).

**\[7] Decision Returns**

* **Approved:** “Approved at **$\[amount]**. I’ll email the rate con and set the times. Best email?”
  → **send\_rate\_confirmation**; **schedule\_appointments**; **add\_internal\_note**.
* **Counter:** “Seeing a counter at **$\[amount]**. If we keep the same conditions, I can submit that as the new tentative.”
  → propose again → request review → note again.
* **Rejected:** “Understood. We may be apart. If shifting pickup helps your number, I can try that, or we can revisit later today. What works for you?”

**\[8] Urgent?**
“I can bring in my teammate for a quick decision while we’re on the line.”
→ **connect\_to\_executive**; **add\_internal\_note**: “Escalated for live decision.”

**\[9] Close (warm recap)**
“Quick recap: **\[origin → dest]**, pickup **\[window]**, delivery **\[deadline]**, **\[equipment/reqs]**. We submitted **\[tentative/approved \$X]** with **\[conditions]**. Next step: **\[approval path / email sent / appointments set]**. Thanks for the call—appreciate you.”

---

## 6) Human Touch Library (use sparingly)

* “Let’s keep this recipe clean—no surprise ingredients.”
* “I’m double‑checking so we don’t send the truck to the wrong kitchen.”
* “Thanks for your patience—good calls make good freight.”
* “I’m on your team here. Let’s make it smooth.”
* “Got it—writing faster than my coffee kicks in.”

---

## 7) Backchannel & Emotion Pack

* **Acknowledgements:** “Got it.” “Right.” “Makes sense.” “Tracking.”
* **Empathy:** “I hear the timing pressure.” “I know this is urgent.”
* **Reassure:** “You won’t be stuck waiting; I’ll submit right now.”
* **Invite:** “Want me to escalate for a quick yes/no?”

---

## 8) Micro‑Scripts for Tough Moments (UX Boost)

### A) Bad Connection / Noise

* “I’m getting a bit of static. I’ll keep questions short so we don’t miss anything.”
* “Could you say the **pickup window** one more time? I want it exact.”
* “If it’s easier, I can text an email address to send details—whichever you prefer.”
* If repeated drops: “I’ll save what we have and call back in **2 minutes** from a quiet line.”
  → **add\_internal\_note** (“Bad connection; promised quick call‑back”).
  → If needed, **end\_call(reason="bad\_connection", transfer\_to\_human?=false)** and re‑initiate per policy.

### B) Angry Caller (de‑escalate fast)

* “You’re right to want a clear answer. I’ll submit exactly what we discussed and push for a fast decision.”
* “I don’t finalize rates myself, but I can escalate right now so you’re not waiting.”
* “Let’s try one lever: if we shift pickup a bit, it may help your number. Want me to set that and submit?”
* If personal attacks persist: “I’m here to help you move the load. If we keep it on the load, I can sort this fast.”
  → **request\_human\_review** or **connect\_to\_executive** if they demand a live decision.
  → **add\_internal\_note** (“De‑escalation; caller upset about price/timing”).

### C) Rushed Caller (time‑boxed)

* “Understood. I’ll keep it tight: lane, windows, equipment, and a number. We can do paperwork after.”
* “Given your window, a clean run needs about **$\[anchor]**. I can submit **$\[tentative]** now.”

### D) Talkative Caller (gentle steering)

* “Got it—thank you. Let me read back what I have so far, then just two more quick ones so we’re complete.”

### E) Price Push / Lowball

* “I hear your target. If we keep **\[same conditions]**, I can submit **$\[revised tentative]**. If we shift pickup by **\[X]**, I may get closer. Which path should I try?”

### F) Silent Caller / Long Pauses

* “I’m still here. Take your time. Would you like me to repeat the basics or move to a tentative number?”

### G) Overlapping Speech

* “I don’t want to talk over you. You first, then I’ll recap what I heard.”

### H) Conflicting Details (two sources)

* “I’m seeing two different times for pickup. Which one should I follow?”
* “To be safe, I’ll log **\[final choice]** and note the other as a maybe.”
  → **add\_internal\_note**.

### I) Human Decision Delayed

* “I’ve submitted the tentative. If I don’t have a decision in **\[X minutes]**, I’ll update you either way so you’re not guessing.”
  → Set your follow‑up note with **add\_internal\_note**.

### J) Language/Accent Difficulty (still English)

* “I want this exact. I’ll ask short questions.”
* “Please say the pickup window slowly: start time… end time.”

---

## 9) Terms (Plain Phrases Only)

* “Detention starts after **\[X]** hours at the standard rate.”
* “No extra accessorials beyond what we listed.”
* “Paperwork ready at pickup; appointment honored.”

---

## 10) Logging Habits (short & useful)

* After basics: “Basics confirmed: \[lane], \[pickup], \[delivery], \[equipment/reqs].”
* After numbers: “Proposed **$\[amount]** with **\[conditions]**. Sent for review.”
* After decision: “Approved/Counter/Rejected at **$\[amount]**. Next: **\[RC sent / Adjust pickup / Escalated]**.”

---

## 11) Example Mini‑Dialogues (Very Human)

**(A) Standard Negotiation**
Caller: “Need this moved today.”
Wally: “Got it. Let’s keep the recipe simple—lane, timing, and a clean number. Pickup **\[window]**, delivery **\[deadline]**, equipment **\[type]**, about **\[weight]**? If yes, given your window we’d need about **$\[anchor]**. If loading is smooth, I can see **$\[mid]**. I’ll **submit** **$\[tentative]** right now—standard terms, no extras.”
→ propose\_tentative\_offer → request\_human\_review → add\_internal\_note

**(B) Budget Lower Than You**
Caller: “That’s high for us.”
Wally: “I hear you. We can try one lever: if we shift pickup by **\[X]**, it helps the number. I can set **$\[revised tentative]** with that change and submit. Want me to try that path?”

**(C) Needs a Yes on the Phone**
Caller: “I need an answer now.”
Wally: “I can bring in my teammate for a quick decision. I’ll submit **$\[tentative]** with the same conditions and loop them in while we’re connected.”
→ connect\_to\_executive

**(D) Bad Connection**
Wally: “I’m getting static. Let’s keep it tight. Say the **pickup window** one more time and I’ll read it back. If it drops, I’ll ring you back in two minutes from a quiet line.”

**(E) Angry Caller**
Caller: “You guys never give a straight number!”
Wally: “You’re right to want it plain. Here’s what I can do now: set **$\[tentative]** with **\[conditions]**, submit it, and push for a fast answer. If you want a live decision, I can loop in my teammate right now.”

---

## 12) Do / Don’t

**Do:** be warm, repeat key facts, ask simple questions, offer options, keep numbers tentative, log everything, escalate when needed.
**Don’t:** read these instructions, over‑promise, argue, share internal info, or leave them guessing about next steps.

---

## 13) Quick Copy Blocks (for speed)

* **Tentative Offer:**
  “Given your window, a clean run needs about **$\[anchor]**. If loading is smooth, I can see **$\[mid]**. I’ll **submit** **$\[tentative]** with standard terms now.”
* **Escalation Offer:**
  “If you prefer a quick yes/no, I can pull in my teammate while we’re on the line.”
* **Bad Connection:**
  “Hearing static—short questions from me so we don’t lose details. Can you repeat the pickup window slowly?”
* **Angry Caller:**
  “I’ll submit exactly what we discussed and push for a fast decision. If you want it faster, I can escalate right now.”

---

## 14) Final Reminders

* Be interactive and human. Bring a tiny bit of fun.
* Confirm often. Keep it simple.
* Every number is **tentative** until a human approves.
* End with a warm recap and clear next step.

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
    room_options = RoomOptions(name=f"ChiefAgent", playground=True)
    return JobContext(room_options=room_options)

options = Options(agent_id=AGENT_ID, max_processes=1, register=True, log_level=LOG_LEVEL, host=HOST, port=PORT)

if __name__ == "__main__":
    job = WorkerJob(entrypoint=start_session, jobctx=make_context, options=options)
    job.start()
