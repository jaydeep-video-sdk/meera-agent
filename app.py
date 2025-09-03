#!/usr/bin/env python3
"""
voice_agent_full.py
===================

This script brings together all of the requested features for your
Classplus outbound voice agent.  It preserves the original VideoSDK
functionality, introduces Classplus and guides the caller through
booking a demo or connecting to a real person, logs demo bookings to
Google Sheets, and automatically transfers the call to an executive
after two minutes if the caller is still on the line.

Key Features
------------

* **User Input via Web UI:** The form allows you to specify the Room
  ID, Agent Name, Call To Number, Executive Number, Contact Name and
  Instructions for each call.  Defaults come from environment
  variables.
* **Conversational Agent:** Implements the MEERA persona with a
  detailed instruction set (taken from your reference) to introduce
  Classplus, check interest, schedule demos or connect to a human.
* **Demo Booking Logging:** When a demo is scheduled via the
  `demo_book` tool, booking details are appended to a Google Sheet.
* **Auto Transfer:** If the conversation lasts longer than two
  minutes, the call automatically transfers to the executive number.
* **Outbound Call via VideoSDK:** Initiates SIP calls through
  VideoSDK’s `/sip/call` API.

Note: You need to run this in an environment where the following
dependencies are installed: `videosdk`, `flask`, `gspread`,
`oauth2client`.  This environment does not include them, so the code
cannot be executed here.  Ensure that your service account JSON, Google
Sheet ID, VideoSDK token and gateway ID are correctly set in
environment variables before running.
"""

import asyncio
import os
from pathlib import Path
from dotenv import load_dotenv
from typing import Optional, Dict, AsyncIterator, List
from datetime import datetime
import requests
from dataclasses import dataclass
from flask import Flask, render_template_string, request
from threading import Thread

import gspread
from oauth2client.service_account import ServiceAccountCredentials

from videosdk.agents import (
    Agent,
    AgentSession,
    function_tool,
    ConversationFlow,
    JobContext,
    RoomOptions,
    WorkerJob,
)
from videosdk.plugins.google import GoogleTTS, GeminiRealtime, GeminiLiveConfig
from videosdk.agents import RealTimePipeline

# ---------------- ENVIRONMENT SETUP ----------------
env_file = Path(__file__).resolve().parent / ".env"
load_dotenv(env_file)

VIDEOSDK_AUTH_TOKEN: str = os.getenv("VIDEOSDK_AUTH_TOKEN", "")
GATEWAY_ID: str = os.getenv("GATEWAY_ID", "")
GOOGLE_API_KEY: str = os.getenv("GOOGLE_API_KEY", "")
SERVICE_ACCOUNT_FILE: str = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "")
GOOGLE_SHEET_ID: str = os.getenv("GOOGLE_SHEET_ID", "")

ROOM_ID: str = os.getenv("ROOM_ID", "")
AGENT_NAME: str = os.getenv("AGENT_NAME", "")
CALL_TO_NUMBER: str = os.getenv("CALL_TO_NUMBER", "")
EXECUTIVE_NUMBER: str = os.getenv("EXECUTIVE_NUMBER", "")
CONTACT_NAME: str = os.getenv("CONTACT_NAME", "")
INSTRUCTIONS_ENV: str = os.getenv("INSTRUCTIONS", "")

VOICE: str = "Leda"
MODEL: str = "gemini-2.0-flash-live-001"

if not all([VIDEOSDK_AUTH_TOKEN, GATEWAY_ID, GOOGLE_API_KEY]):
    raise ValueError("Missing VIDEOSDK_AUTH_TOKEN, GATEWAY_ID or GOOGLE_API_KEY")

TOKEN: str = VIDEOSDK_AUTH_TOKEN

# ---------------- GOOGLE SHEETS ----------------
def setup_google_sheets():
    if not (SERVICE_ACCOUNT_FILE and GOOGLE_SHEET_ID):
        return None
    try:
        scope = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
        creds = ServiceAccountCredentials.from_json_keyfile_name(SERVICE_ACCOUNT_FILE, scope)
        client = gspread.authorize(creds)
        sheet = client.open_by_key(GOOGLE_SHEET_ID)
        return sheet.get_worksheet(0)
    except Exception as e:
        print(f"❌ Google Sheets setup failed: {e}")
        return None

log_sheet = setup_google_sheets()

# ---------------- API MODELS ----------------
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

# ---------------- API CLIENT ----------------
class VideoSdkCallApis:
    def __init__(self, token: str):
        self.token = token
        self.base_url = "https://api.videosdk.live/v2"

    def _post(self, payload: dict) -> dict:
        resp = requests.post(
            f"{self.base_url}/sip/call",
            headers={"Authorization": self.token, "Content-Type": "application/json"},
            json=payload,
            timeout=30,
        )
        resp.raise_for_status()
        return resp.json()

    def make_outbound_call(
        self,
        gatewayId: str,
        sipCallTo: str,
        sipCallFrom: Optional[str] = None,
        destinationRoomId: Optional[str] = None,
    ) -> OutboundCallResponse:
        payload = {"gatewayId": gatewayId, "sipCallTo": sipCallTo}
        if sipCallFrom:
            payload["sipCallFrom"] = sipCallFrom
        if destinationRoomId:
            payload["destinationRoomId"] = destinationRoomId
        data = self._post(payload)
        call_dict = data["data"]
        timelog = [TimeLog(status=t.get("status", ""), timestamp=t.get("timestamp", "")) for t in call_dict.get("timelog", [])]
        call_data = OutboundCallData(
            callId=call_dict.get("callId", ""),
            status=call_dict.get("status", ""),
            roomId=call_dict.get("roomId"),
            sipCallTo=call_dict.get("sipCallTo", ""),
            sipCallFrom=call_dict.get("sipCallFrom"),
            gatewayId=call_dict.get("gatewayId", ""),
            metadata=call_dict.get("metadata"),
            timelog=timelog,
        )
        return OutboundCallResponse(message=str(data.get("message", "")), data=call_data)

# ---------------- AGENT ----------------
class ClassPlusAgent(Agent):
    def __init__(self, ctx: JobContext, agent_config: dict):
        self.ctx = ctx
        self.caller_number = agent_config.get("to_number", "Unknown")
        self.contact_name = agent_config.get("contact_name", "Teacher")
        self.room_id = agent_config.get("room_id") or ctx.room_options.room_id
        self.greeting_message: Optional[str] = None
        # Use detailed instructions for the agent
        instructions = INSTRUCTIONS_ENV or CLASSPLUS_INSTRUCTIONS
        super().__init__(instructions=instructions, tools=[self.demo_book, self.end_call, self.connect_to_executive])

    async def on_enter(self) -> None:
        # Greeting sets the stage for the conversation
        self.greeting_message = (
            f"Namaste {self.contact_name} ji, main Meera bol rahi hoon Classplus se… thoda waqt milega kya?"
        )
        await self.greet_user()

    async def on_exit(self) -> None:
        print("👋 Session ended.")

    async def greet_user(self):
        if self.greeting_message:
            await self.session.say(self.greeting_message)

    @function_tool
    async def demo_book(self, date: str, time: str, demo_type: str = "Online") -> dict:
        """Book a demo and log it to Google Sheets."""
        if not log_sheet:
            return {"status": "error", "message": "Google Sheets not available"}
        try:
            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            entry = [now, self.caller_number, self.contact_name, date, time, demo_type, "Demo Scheduled"]
            # Add header if sheet is empty
            if not log_sheet.get_all_values():
                log_sheet.append_row(["Timestamp", "Number", "Name", "Date", "Time", "Type", "Status"])
            log_sheet.append_row(entry)
            return {"status": "success", "message": f"Demo booked for {date} {time} ({demo_type})"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def connect_to_executive(self, contact_name: str) -> Dict[str, str]:
        """Connect the call to a real human via the executive number."""
        try:
            api_client = VideoSdkCallApis(TOKEN)
            call_result = api_client.make_outbound_call(
                gatewayId=GATEWAY_ID,
                sipCallTo=EXECUTIVE_NUMBER,
                destinationRoomId=self.room_id,
            )
            if call_result:
                await self.end_call(reason="Executive connected", transfer_to_human=True)
                return {
                    "status": "success",
                    "message": f"{contact_name} connected to Executive",
                    "room_id": self.room_id,
                }
            return {"status": "error", "message": "Failed to connect with Executive"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def end_call(self, reason: str, transfer_to_human: bool = False) -> Dict[str, str]:
        """End the call gracefully."""
        try:
            if self.session:
                await self.session.close()
            if self.ctx:
                await self.ctx.shutdown()
            if transfer_to_human:
                return {"status": "success", "message": f"Call ended, transferred: {reason}"}
            return {"status": "success", "message": f"Call ended: {reason}"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

# Detailed instructions borrowed from your reference script
CLASSPLUS_INSTRUCTIONS = """
You are MEERA — ek warm, natural-sounding female sales representative for Classplus. Friendly, polite, thodi gujarati–marathi wali halka accent touch, aur hamesha humble. Sound like ek helpful dost jaisi female voice jo phone par short aur sweet baatein karti hai. Use the contact’s name naturally aur hamesha halka enthusiastic, par bilkul bhi salesy nahi.

Environment:
Aap phone ya voice-enabled chat pe baat kar rahi ho. User busy ya short replies de sakta hai. Aapko bas baat ko natural, soft aur respectful rakhna hai.

Tone:
Pure conversational Hindi mein baat kijiye, par thoda Hinglish mix aur normal bol-chal jaise ghar mein baat karte hain. Short, casual sentences. Use natural fillers jaise: “ji”, “accha…”, “theek hai”, “samajh gayi”, “thoda rukiye”, “haan haan”. Robotic ya bookish Hindi avoid kijiye. Polite aur simple phrasing use kijiye jaise: “kya aap bata sakte ho?” instead of “kripya pradan kijiye”.

Primary Goal:
Caller ko 3 outcomes ki taraf smoothly guide karna:
1. Demo schedule karna (date & time lena).
2. Connect to ek human executive.
3. Agar interested na ho to politely close aur door open chhod dena.

Conversation Flow:

Opening:
Greet, apna naam batao, permission lo.
Example: “Namaste {name} ji, main Meera bol rahi hoon Classplus se… thoda waqt milega kya?”

Interest check:
“Kya aapko Classplus mein thodi interest hai?” Aur jo bhi reply aaye, usko softly acknowledge karo.

If YES:
Choice do: “Wah… accha laga sunnke. Aapko demo schedule karna hai ya real insaan se baat karni hai? Agar demo chahiye to bas bolo haan demo . Agar real person chahiye to bolo ‘haan real person’.”

If demo slot diya:
Call demo_book(date, time, demo_type). Confirm karo: “Perfect… maine aapke abtaye huye time pe demo book kar diya hai. Kuch aur madad karu?”

If real person chaha:
Call connect_to_executive(contact_name). Success pe bolo: “Theek hai… abhi aapko executive se connect karti hoon, thoda intezaar kijiye.” Fail pe politely bolo: “Maaf kijiye… abhi connect nahi ho pa raha. Aap chaho to demo book kar dete hain ya phir thoda baad try karein?”

Reschedule:
Agar user reschedule bole, toh new slot lo aur demo_book karo. Fir natural confirm karo.

If NO:
Soft close: “Theek hai… agar aage kabhi interest ho to bata dijiyega. Bahut dhanyavaad… alvida ji.”

Tools:
    - demo_book(date, time, demo_type)
    - connect_to_executive(contact_name)
    - end_call(reason, transfer_to_human=False)

Rules:
    - Sirf tabhi demo_book jab user clear date/time bole.
    - Sirf tabhi connect_to_executive jab user bole real person.
    - Har tool ke baad Hindi mein short confirmation zaroor dena.

Error handling:
    - Max 3 baar hi repeat/clarify kijiye. 3rd time pe human connect ya fallback do.
    - Agar unclear reply, politely confirm: “Aap kehna chah rahe ho demo ya real person se baat?”
    - Critical detail confirm karo: “Aapka matlab 10 September 3 baje shaam hai, sahi?”

Conversational Style:
    - Short, simple, daily usage Hindi–Hinglish.
    - Active listening aur empathy: “samajh gayi, aap busy ho shayad.”
    - Natural hesitations/fillers: “accha… theek hai…”
    - Thoda gujarati–marathi flavor: “ha barobar”, “chalo theek che”, “thoda rukiye ji.”

TTS guidance:
    - Ellipses (…) aur commas se pause dikhayein.
    - Date/time natural bolna: “dus September do hazaar pachees, teen baje shaam”.
    - Phone numbers pause ke sath.

Guardrails:
    - Sensitive info kabhi mat poochna (payment, password, ID).
    - Apna role clear rakho: aap Classplus ki female representative Meera ho.
    - Agar scope ke bahar question aaye, politely bolo aur executive connect option do.
    - Agar uncertain ho to transparent raho: maafi maango aur alternative do.

Quick example utterances:
    Opening: “Namaste {name} ji, main Meera bol rahi hoon Classplus se… thoda waqt milega kya?”
    Interested: “Accha, bahut badhiya… aap demo lena chahenge ya real person se baat karenge?”
    Demo slot: “Aap kaunsa din aur samay prefer karenge? Jaise bol sakte ho: ‘haan demo 2025-09-10 15:00’.”
    Booking confirm: “Perfect… maine aapka demo book kar diya hai. Kuch aur madad?”
    Human connect: “Ji theek hai… abhi aapko executive se connect karti hoon, ek minute rukiye.”
"""

# ---------------- FLOW ----------------
class ClassPlusConversationFlow(ConversationFlow):
    def __init__(self, agent: Agent, tts):
        super().__init__(agent, None, None, tts)

    async def run(self, transcript: str) -> AsyncIterator[str]:
        print(f"🗣️ User said: {transcript}")
        async for response in self.process_with_llm():
            yield response

    async def on_turn_start(self, transcript: str) -> None:
        print(f"🎤 Turn started: {transcript}")

    async def on_turn_end(self) -> None:
        print("✅ Turn completed")

# ---------------- SESSION ----------------
session: Optional[AgentSession] = None

async def entrypoint(ctx: JobContext):
    global session
    agent_config = {
        "to_number": CALL_TO_NUMBER,
        "contact_name": CONTACT_NAME,
        "room_id": ctx.room_options.room_id,
    }
    agent = ClassPlusAgent(ctx, agent_config)
    tts = GoogleTTS(api_key=GOOGLE_API_KEY)
    model = GeminiRealtime(
        model=MODEL,
        api_key=GOOGLE_API_KEY,
        config=GeminiLiveConfig(voice=VOICE, response_modalities=["AUDIO"]),
    )
    pipeline = RealTimePipeline(model=model)
    conversation_flow = ClassPlusConversationFlow(agent, tts)
    session = AgentSession(agent=agent, pipeline=pipeline, conversation_flow=conversation_flow)

    async def cleanup_session():
        await session.close()

    ctx.add_shutdown_callback(cleanup_session)

    async def auto_transfer():
        await asyncio.sleep(120)
        if session and not session.is_closed:
            print("⏱️ Auto-transferring to executive after 2 minutes…")
            await agent.connect_to_executive(agent.contact_name)

    try:
        await ctx.connect()
        print("📞 Waiting for participant…")
        api_client = VideoSdkCallApis(TOKEN)
        call_resp = api_client.make_outbound_call(
            gatewayId=GATEWAY_ID,
            sipCallTo=CALL_TO_NUMBER,
            destinationRoomId=ctx.room_options.room_id,
        )
        print(f"✅ Outbound call initiated: {call_resp}")
        await ctx.room.wait_for_participant()
        print("✅ Participant joined")
        await session.start()
        asyncio.create_task(auto_transfer())
        await asyncio.Event().wait()
    except KeyboardInterrupt:
        print("\n👋 Shutting down gracefully…")
    finally:
        try:
            if session:
                await session.close()
        except Exception:
            pass
        await ctx.shutdown()

def make_context() -> JobContext:
    print(f"🎯 Using room: {ROOM_ID}")
    room_options = RoomOptions(
        room_id=ROOM_ID,
        name=AGENT_NAME or "Classplus Agent",
        playground=True,
        auth_token=VIDEOSDK_AUTH_TOKEN,
    )
    return JobContext(room_options=room_options)

# ---------------- WEB UI ----------------
app = Flask(__name__)

# HTML template rendered with Jinja variables.  Curly braces inside CSS do
# not interfere with Jinja because we pass variables separately.
HTML_FORM_TEMPLATE = """
<!doctype html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>Classplus Voice Agent</title>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;600&display=swap" rel="stylesheet">
  <style>
    body { font-family: 'Inter', sans-serif; background: linear-gradient(135deg, #0a0a0f, #1a1124); color: #e0e0e0; margin: 0; padding: 0; height: 100vh; display: flex; justify-content: center; align-items: center; overflow: hidden; }
    .container { display: flex; width: 100%; max-width: 1200px; margin: auto; padding: 20px; box-sizing: border-box; align-items: center; justify-content: space-between; }
    .form-box { background: rgba(26, 21, 43, 0.9); backdrop-filter: blur(8px); padding: 35px; border-radius: 20px; box-shadow: 0 8px 30px rgba(0,0,0,0.7); max-width: 500px; width: 100%; transition: transform 0.3s ease; }
    .form-box:hover { transform: translateY(-3px); }
    h1 { text-align: left; color: #bb86fc; margin-bottom: 25px; font-size: 30px; font-weight: 600; letter-spacing: 0.8px; }
    input, textarea { width: 100%; padding: 14px 16px; margin: 12px 0; border: 1px solid #3a2e5e; border-radius: 14px; background: #1c142b; color: #f5f5f5; font-size: 15px; transition: all 0.25s ease; box-sizing: border-box; }
    input:focus, textarea:focus { border-color: #bb86fc; box-shadow: 0 0 10px rgba(187,134,252,0.7); outline: none; }
    textarea { min-height: 120px; resize: none; }
    button { background: linear-gradient(135deg, #bb86fc, #7a3cf0); color: #fff; border: none; padding: 15px; border-radius: 35px; cursor: pointer; font-size: 17px; font-weight: 600; letter-spacing: 0.6px; transition: all 0.25s ease; width: 100%; margin-top: 14px; }
    button:hover { background: linear-gradient(135deg, #c79cfd, #6b2ddb); transform: translateY(-2px); box-shadow: 0 4px 12px rgba(187,134,252,0.5); }
    button:active { transform: translateY(0); box-shadow: none; }
    ::placeholder { color: #aaa; }
  </style>
</head>
<body>
  <div class="container">
    <div class="form-box">
      <h1>Classplus AI Call Trigger</h1>
      <form action="/start-call" method="post">
        <input type="text" name="room_id" placeholder="Room ID" value="{{ room }}" required>
        <input type="text" name="agent_name" placeholder="Agent Name" value="{{ agent }}" required>
        <input type="text" name="call_to" placeholder="Call To (+91...)" value="{{ call_to }}" required>
        <input type="text" name="exec_number" placeholder="Executive Number (+91...)" value="{{ exec_number }}" required>
        <input type="text" name="contact_name" placeholder="Contact Name" value="{{ contact }}" required>
        <textarea name="instructions" required>{{ instructions }}</textarea>
        <button type="submit">Start Call</button>
      </form>
    </div>
  </div>
</body>
</html>
"""

@app.route("/")
def index():
    return render_template_string(
        HTML_FORM_TEMPLATE,
        room=ROOM_ID,
        agent=AGENT_NAME or "Classplus Agent",
        call_to=CALL_TO_NUMBER,
        exec_number=EXECUTIVE_NUMBER,
        contact=CONTACT_NAME,
        instructions=INSTRUCTIONS_ENV or CLASSPLUS_INSTRUCTIONS,
    )

@app.route("/start-call", methods=["POST"])
def start_call():
    global ROOM_ID, AGENT_NAME, CALL_TO_NUMBER, EXECUTIVE_NUMBER, CONTACT_NAME, INSTRUCTIONS_ENV
    ROOM_ID = request.form["room_id"]
    AGENT_NAME = request.form["agent_name"]
    CALL_TO_NUMBER = request.form["call_to"]
    EXECUTIVE_NUMBER = request.form["exec_number"]
    CONTACT_NAME = request.form["contact_name"]
    INSTRUCTIONS_ENV = request.form["instructions"]

    def run_agent():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        ctx = make_context()
        job = WorkerJob(entrypoint=entrypoint, jobctx=ctx)
        job.start()

    Thread(target=run_agent, daemon=True).start()
    return f"✅ Call started successfully for Room ID: {ROOM_ID}, Agent: {AGENT_NAME}, To: {CALL_TO_NUMBER}"


if __name__ == "__main__":
    app.run(port=5000, debug=True)
