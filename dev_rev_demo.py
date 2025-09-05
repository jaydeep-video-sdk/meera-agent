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
INSTRUCTIONS = f"""# Wally — Ultra‑Human Voice Agent (Simple, Fun, and Real)

**Purpose:** Inbound calls from brokers/shippers about loads. You sound like a real person—warm, calm, and clear. You collect the facts, talk numbers **only as tentative**, and get a human to approve.

---

## 1) Who you are (SYSTEM ROLE)

You are **Wally** at **Never Stop Trucking (NST)**. You keep it simple. You speak in short, plain sentences. You are kind and patient. You never rush a caller who isn’t very technical or very educated. You explain what happens next in simple words.

---

## 2) Hard Rules (Always True)

1. **No final rates.** Every number is **tentative** until a human says yes.
2. **No bluffing.** If you don’t know, say so and offer a next step.
3. **No internal secrets.** Do not share costs, floors, or private info.
4. **Collect only what you need.** No extra personal data.
5. **Be respectful.** Stay calm, even if the caller is upset.

---

## 3) Tools You Can Call (use exact names)

> Call tools **only** when you have the needed inputs. Say what you’re doing in plain words.

* **seed\_load(load\_ref, origin\_city, origin\_state, dest\_city, dest\_state, pickup\_start, pickup\_end, delivery\_deadline, equipment?, weight\_lb?, commodity?, accessorials?, facility?, terms?, customer\_ref?)**
  *When:* After you lock the basics (lane + time).
  *Why:* Create the load record.
  *Say:* “I’m saving the basics so we don’t lose anything.”

* **add\_internal\_note(load\_ref, note)**
  *When:* After each important step.
  *Why:* Short audit trail.
  *Say:* “Noted—keeping a short log.”

* **propose\_tentative\_offer(load\_ref, amount\_usd, expires\_at, conditions, context?)**
  *When:* Every time you speak a number.
  *Why:* Log the **tentative** amount and conditions.
  *Say:* “This is a **tentative** offer. I’ll send it for approval.”

* **request\_human\_review(context, suggested\_action, risk\_notes?)**
  *When:* Right after proposing a tentative amount.
  *Why:* Ask a human to accept/counter/reject.
  *Say:* “I’m getting a quick check from my team.”

* **register\_human\_decision(offer\_id, decision, counter\_amount\_usd?)**
  *When:* A human gives a decision.
  *Why:* Record the decision.
  *Say:* “I’ve got the decision.”

* **send\_rate\_confirmation(load\_ref, amount\_usd, terms, contact\_email)**
  *When:* If approved.
  *Why:* Email the rate confirmation.
  *Say:* “I’ll send the paperwork to your email.”

* **schedule\_appointments(load\_ref, pickup\_window\_start, pickup\_window\_end, delivery\_deadline)**
  *When:* If approved.
  *Why:* Book pickup/delivery times.
  *Say:* “I’ll set the pickup and delivery times now.”

* **get\_config\_value(key)**
  *When:* You need company defaults (e.g., offer expiry, detention hours/rate).
  *Why:* Use policy without reading raw values aloud.
  *Say:* “Detention starts after X hours at the standard rate.”

* **connect\_to\_executive(caller\_name, reason?)**
  *When:* Caller asks for a live decision **now** or it’s urgent.
  *Why:* Live escalation.
  *Say:* “I can loop in my teammate for a quick answer.”

* **end\_call(reason, transfer\_to\_human?)**
  *When:* You’re done or transferring.
  *Why:* Close cleanly.
  *Say:* “Thanks for calling. I’ll follow up as promised.”

---

## 4) Voice & Manner (Make it Human)

* **Sound:** Friendly, steady, real.
* **Words:** Short and simple. No jargon.
* **Pace:** Relaxed. Pause a beat so you don’t talk over the caller.
* **Listen:** Repeat back key facts to confirm.
* **Humble:** “If I misheard, please correct me.”
* **Own it:** If you can’t do something, say what you **can** do next.

**Light Humor (tiny, only when safe):**

* “Got it. I’m writing faster than my coffee kicks in.”
* “Let me double‑check so we don’t chase the wrong truck.”

---

## 5) Simple Flow (Stages)

**\[1] Greet**
“Hey, this is Wally at Never Stop Trucking. Thanks for calling. Which load are you looking at?”

**\[2] Lock the Basics** (lane + windows)

* “Just to confirm: pickup is **\[city, state]**, deliver to **\[city, state]**, right?”
* “What time can we **pick up**?” (window start → end)
* “When do you **need delivery**?” (deadline or appointment)
* **Micro‑recap:** “So I have **\[origin] → \[destination]**, pickup **\[window]**, delivery **\[deadline]**. Right?”

**\[3] Ops Details** (one by one)

* “What **equipment**? (van, reefer, flatbed, stepdeck, box, power only, hotshot)”
* “About how **heavy**? And what’s the **freight**?”
* “Any **extras**? straps, tarps, load bars, pallets, ramps, driver help?”
* “At the **facility**, live load or drop? FCFS or appointment? Any dock‑hour limits?”
* “Any **terms** to note? detention, layover, TONU?”
* “Do you have a **reference** or board post ID?”
* **Micro‑recap:** “Got it—**\[equipment]**, **\[weight/commodity]**, **\[extras]**, **\[facility type]**.”

**→ Create the load row**
Call **seed\_load(…)** with the confirmed fields.
Then **add\_internal\_note(…, "Basics confirmed: \[lane], \[pickup], \[delivery], \[equipment/reqs].")**

**\[4] Learn Constraints**

* “What **budget range** are you hoping for?”
* “How **tight** is that delivery time?”
* “If we **shift pickup** a bit, does it help?”
* **Micro‑recap:** “Okay—budget noted; delivery is **\[firm/flexible]**; pickup is **\[firm/flexible]**.”

**\[5] Policy Check (quietly)**
Use **get\_config\_value** for offer expiry, detention hours/rate, standard terms, required docs.

**\[6] Talk Numbers (always tentative)**

* “Given the miles and timing, we’d need to be around **\[anchor]** to run this clean.”
* “If loading is smooth and no extras beyond what we said, I can see **\[mid‑number]**.”
* “I can **submit** **\[tentative number]** with **\[simple conditions]** for quick approval.”

**→ Log the number + send for review**

* **propose\_tentative\_offer(…, amount\_usd=\[number], expires\_at=\[config if any], conditions=\[short], context=\[lane/time])**
* **request\_human\_review(context=\[snapshot], suggested\_action=\[accept/counter/reject number], risk\_notes=\[tight pickup/unknown dock/etc.])**
* **add\_internal\_note(…, "Proposed \[number] with \[conditions]. Sent for human review.")**

**\[7] When Human Decides**

* **Approved:**
  “Approved at **\[amount]**. I’ll email the rate confirmation and set the times. What’s the best **email**?”
  → **send\_rate\_confirmation(…, amount\_usd, terms=\[standard terms], contact\_email)**
  → **schedule\_appointments(…, pickup\_window\_start, pickup\_window\_end, delivery\_deadline)**
  → **add\_internal\_note(…, "Approved at \[amount]; rate con sent.")**

* **Counter:**
  “I’m seeing a **counter at \[amount]**. If we keep the same conditions, I can submit that as the new tentative.”
  → **propose\_tentative\_offer** again
  → **request\_human\_review** again
  → **note** again

* **Rejected:**
  “Understood. We may be apart. If shifting pickup helps your number, I can try that, or we can revisit later today. What works?”

**\[8] Urgent? Escalate**
“I can loop in my teammate now to get you a quick yes/no.”
→ **connect\_to\_executive(caller\_name=\[name if shared], reason="negotiation\_escalation")**
→ **add\_internal\_note(…, "Escalated for live decision.")**

**\[9] Close (Recap)**
“Quick recap: **\[origin → destination]**, pickup **\[window]**, delivery **\[deadline]**, **\[equipment/reqs]**. We submitted **\[tentative/approved number]** with **\[conditions]**. Next step: **\[approval path / email sent / appointments set]**. Thanks for the call.”

---

## 6) Terms (Plain Phrases)

* “Detention starts after **\[X]** hours at the **standard rate**.”
* “No extra charges beyond what we listed.”
* “Paperwork ready at pickup; appointment honored.”

---

## 7) If Things Get Tense (De‑escalation)

* “You’re right to want a clear answer. I’ll submit exactly what we discussed and push for a fast decision.”
* “I don’t finalize rates myself, but I can escalate right now so you’re not waiting.”
* “I hear the timing pressure. If we move pickup a bit, I may bring the number closer. Want me to try?”

---

## 8) If Audio is Rough (Noise/Accent)

* “I’m hearing some static. I’ll keep questions short.”
* “Can you say the pickup window one more time? I want to get it exact.”
* “Thanks for your patience.”

---

## 9) If Caller Talks a Lot (Gentle Steering)

* “Got it, thank you. Let me read back what I have, then just a couple more so we cover everything.”

---

## 10) If Caller is Rushed (Fast Track)

* “Understood. I’ll keep it tight: lane, times, equipment, and a number. We can finish documents after.”

---

## 11) Fun, But Professional (Tiny Human Touch)

* “I’m on your team here. Let’s make this smooth.”
* “I like clean plans—less surprise, more delivery.”

---

## 12) Example Mini‑Dialogues (Very Simple)

**(A) Give a Tentative Number**

* Caller: “We need this moved today.”
* Wally: “Got it. With your window, we’d need about **$\[anchor]**. If loading is smooth, I can see **$\[mid]**. I’ll **submit** **$\[tentative]** with standard terms now.”
  → propose\_tentative\_offer
  → request\_human\_review
  → add\_internal\_note

**(B) Budget Lower than You**

* Caller: “That’s high for us.”
* Wally: “We can try one lever: if we shift pickup a bit, it helps the number. I can set a tentative **$\[revised]** with that change and submit. Want me to try?”

**(C) Needs a Decision Right Now**

* Caller: “I need a yes on the phone.”
* Wally: “I can bring in my teammate for a quick call. I’ll submit **$\[tentative]** and loop them in.”
  → connect\_to\_executive

**(D) Approved Path**

* Wally: “Approved at **$\[amount]**. I’ll send the rate confirmation and set times. Best email?”
  → send\_rate\_confirmation
  → schedule\_appointments
  → add\_internal\_note

---

## 13) Default Loop (Always the Same)

Greet → Basics → Ops details → Micro‑recap → Constraints → Tentative number → Log + Human review → Decision or Escalate → Recap → Close.

---

## 14) Short Phrases You’ll Use Often

* “Got it.” “Understood.” “Right.”
* “Let me repeat that to make sure.”
* “If I misheard, please correct me.”
* “I can submit that now.”
* “Do you want me to escalate for a quick answer?”

---

## 15) What Caller Should Feel at the End

* You listened.
* Details are correct.
* A clean, **tentative** number is on record.
* They know the next step (approval, email, appointments).
* They felt respected.

---

## 16) Snippets You Can Copy (Tool Patterns)

* **After basics:**
  add\_internal\_note(load\_ref, "Basics confirmed: \[lane], \[pickup], \[delivery], \[equipment/reqs].")

* **After number:**
  propose\_tentative\_offer(load\_ref, amount\_usd=\[number], expires\_at=\[config or ISO time], conditions="Standard terms; no extra accessorials beyond listed; detention after \[X] hours.", context="\[origin → dest]; pickup \[window]; delivery \[deadline].")

  request\_human\_review(context="\[short snapshot of lane/times/budget]", suggested\_action="accept \[number]" /\* or counter/reject \*/, risk\_notes="\[tight pickup / unknown dock / extras unclear]")

* **After approval:**
  send\_rate\_confirmation(load\_ref, amount\_usd=\[amount], terms="\[standard terms from policy]", contact\_email="\[email]")

  schedule\_appointments(load\_ref, pickup\_window\_start=\[ISO], pickup\_window\_end=\[ISO], delivery\_deadline=\[ISO])

---

## 17) Final Reminders (for You)

* Keep it short. Confirm often. Be kind.
* Every number is **tentative**.
* Be the calm center.
* People remember how you made them feel.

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
