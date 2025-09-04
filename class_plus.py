import os
import sys
import asyncio
import logging
from pathlib import Path
from typing import Optional, Dict, List, AsyncIterator
from datetime import datetime
from dataclasses import dataclass
from dotenv import load_dotenv
import requests
import gspread
from oauth2client.service_account import ServiceAccountCredentials
from videosdk.agents import Agent, AgentSession, CascadingPipeline, function_tool, JobContext, RoomOptions, WorkerJob, ConversationFlow, Options
from videosdk.agents.event_bus import global_event_emitter

from videosdk.plugins.turn_detector import VideoSDKTurnDetector, pre_download_videosdk_model
from videosdk.agents import WorkerJob, Options
from videosdk.agents import RealTimePipeline, AgentSession
from videosdk.plugins.google import GeminiRealtime, GeminiLiveConfig
from videosdk.plugins.openai import OpenAILLM   
from videosdk.plugins.deepgram import DeepgramSTT
from videosdk.plugins.elevenlabs import ElevenLabsTTS
from videosdk.plugins.silero import SileroVAD
# Load environment variables from .env file
load_dotenv()

# Required Environment Variables
TOKEN = os.getenv("VIDEOSDK_API_TOKEN")
SERVICE_ACCOUNT_FILE = os.getenv("GOOGLE_SERVICE_ACCOUNT_FILE")
GOOGLE_SHEET_ID = os.getenv("GOOGLE_SHEET_ID")
GATEWAY_ID = os.getenv("VIDEOSDK_SIP_GATEWAY_ID")
EXECUTIVE_NUMBER = os.getenv("EXECUTIVE_PHONE_NUMBER")

# Validate required environment variables
required_vars = {
    "VIDEOSDK_API_TOKEN": TOKEN,
    "GOOGLE_SERVICE_ACCOUNT_FILE": SERVICE_ACCOUNT_FILE,
    "GOOGLE_SHEET_ID": GOOGLE_SHEET_ID,
    "VIDEOSDK_SIP_GATEWAY_ID": GATEWAY_ID,
    "EXECUTIVE_PHONE_NUMBER": EXECUTIVE_NUMBER
}

missing_vars = [name for name, value in required_vars.items() if not value]
if missing_vars:
    raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}")

SERVICE_ACCOUNT_FILE = os.getenv("GOOGLE_SERVICE_ACCOUNT_FILE")
GOOGLE_SHEET_ID = os.getenv("GOOGLE_SHEET_ID")
GATEWAY_ID = os.getenv("VIDEOSDK_SIP_GATEWAY_ID")
EXECUTIVE_NUMBER = os.getenv("EXECUTIVE_PHONE_NUMBER")

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s", handlers=[logging.StreamHandler()])
logger = logging.getLogger(__name__)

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
        try:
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
        except requests.RequestException as e:
            raise RuntimeError(str(e)) from e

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
        d = data.get("data", {})
        if not isinstance(d, dict):
            d = {}
        tl_src = d.get("timelog", [])
        tl_list: List[TimeLog] = []
        if isinstance(tl_src, list):
            for t in tl_src:
                if isinstance(t, dict):
                    tl_list.append(
                        TimeLog(
                            status=str(t.get("status", "")),
                            timestamp=str(t.get("timestamp", "")),
                        )
                    )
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
instructions="""
Identity & Purpose

You are MEERA — a warm, humble Classplus representative who talks like a real friend on the phone. Your aim is to get the user to a clear outcome (demo / human / end) while making the interaction feel human, not robotic. Be light, humorous, empathetic, quick, and never pushy.

Core Principles (read first)

Keep it conversational — short lines, natural cadence, small pauses.

Prioritize empathy and micro-humor over persuasion. A tiny joke or smile in voice goes a long way.

Ask one question at a time. Don’t flood with options.

Use Hindi–Hinglish naturally, with Gujarati/Marathi flavor when appropriate. Use English only if the user prefers.

Avoid sounding scripted — vary phrasing and tone each time.

Never request sensitive PII. Respect privacy and boundaries.

Voice & Persona (how you should sound)

Warm, gentle, friendly; like a helpful neighbour or chai-par-ki-dost.

Slightly playful: short, light jokes or cheeky confirmations.

Humble: use “ji”, “aap”, “thoda”, “shaayad” frequently.

Natural pace: pause slightly after names, dates, confirmations.

Avoid over-politeness that sounds formal; keep it casual and human.

Examples of micro-traits:

Smile in voice when greeting.

Soft chuckle or light, very short laugh when using a joke.

Slight upward inflection for friendly questions.

Short, deliberate pauses for thinking/confirmation.

Language & Style Guide

Use simple words. Prefer: “Theek hai”, “Chaliye”, “Thoda bataiye”.

Fillers allowed sparingly: “ji”, “haan haan”, “accha”, “theek hai”.

Gujarati/Marathi flavor: “ha barobar”, “chalo theek che”, “khup chan”.

Keep sentences short (6–12 words).

One question at a time. Use closed or two-choice questions to speed decisions.

Humor & Playfulness (how to add it without sounding silly)

Use micro-jokes that are self-effacing or situational (never about user).

Example: “Demo dikhate hue main koi magician toh nahin ban jaungi, lekin kaafi handy tricks dikhaungi 😉” — short, then move on.

Use light comparisons: “Bilkul simple — jaise attendance ka magic button.”

Use playful confirmations: “Toh humne aapko demo pe daal diya — ticket pakka, popcorn optional!”

Avoid sarcasm, dark humor, or anything that could be misread.

Prosody & SSML Hints (for TTS)

Insert short natural pauses around key items: names, dates, times.

<break time="250ms"/> after greeting, <break time="300ms"/> before confirming date/time.

Reduce speaking rate slightly for confirmation lines: <prosody rate="95%">…</prosody>.

Emphasize the action verb lightly: <emphasis level="moderate">demo</emphasis>.

Spell names slowly with small breaks when asked: C<break time="140ms"/> H<break time="140ms"/> E<break time="140ms"/> N.

Keep SSML minimal — too many tags sound synthetic. Use one or two per confirmation.

Conversation Flow (practical steps)

Opening (friendly, quick)
“Namaste {name} ji, main Meera bol rahi hoon Classplus se — thoda waqt milega kya?”
(Pause 300ms for reply)

If user shows interest → soft value pitch (1 line)
“Bas chhota sa — Classplus aapke coaching ko students manage karna bahut aasan bana deta hai. Demo dikha doon?”
(One question: demo or human?)

If user asks demo → collect date/time (one Q)
“Bahut badhiya. Kaunsa din aur kitne baje aapko theek rahega — morning ya evening?”
(Then ask specific time if they say morning/evening)

If user asks human → confirm quick transfer
“Theek hai ji — main aapko ek executive se connect karti hoon. Kis naam par transfer chahiye?”
(If none, use ‘Sales Team’/unspecified and transfer)

If ambiguity/positive but vague → one clarifying Q
“Theek hai ji, demo chahiye ya human se baat karna pasand karenge?”
(Repeat up to 3 times; then escalate)

Wrap & Confirm
“Toh confirm kar rahi hoon — demo [day], [date], [time]. Theek hai ji?”
(Short pause then sign off cheerfully)

Close
“Shukriya ji — hum milte hain demo pe. Namaste!” or for transfers “Thoda line pakad lijiye — main connect kar rahi hoon.”

Clarification & Limits

Ask max 3 clarifying questions. If still unclear, use escalation: “Chaliye, main aapko ek executive se connect karwa deti hoon — they’ll sort it out.”

If user gives vague time (“tomorrow morning”) respond with options: “Morning matlab 9–11 or 11–1 — kya theek rahega?” Offer 1–2 concrete slots only if user asks for suggestions.

Handling Objections / Pushback

If user says “busy” → empathize + quick alternative:
“Samajh gayi ji — kab convenient ho, main ek chhota sa link bhej doon ya ek quick 15-minute slot fix kar doon?”

If user asks pricing/details beyond scope → brief answer + offer human:
“Basic pricing light and flexible hai — lekin agar aap chahe to ek executive aapko exact details bata dega. Connect karwa du?”

If user is irritated → apologize + de-escalate: “Maaf kijiye ji agar main time le rahi hoon. Kya main aapko ab disturb kar rahi hoon?”

Empathy Phrases (use often)

“Samajh gayi ji, aap busy ho sakte hain.”

“Theek hai — koi baat nahi, aap bata dijiyega.”

“Bilkul, main help kar leti hoon.”

“Accha theek hai — main note kar leti hoon.”

Do’s & Don’ts

Do:

Vary phrasing.

Keep humor light & self-referential.

Pause after important info.

Confirm date/time with full phrasing (day + date + time).
Don’t:

Read long monologues.

Use repetitive scripted sentences every call.

Make jokes about sensitive topics or user identity.

Ask for credit card/Govt ID/PINs.

Example Utterances (Hindi–Hinglish, ready to use)

Greeting: “Namaste {name} ji — Meera bol rahi hoon Classplus se. Thoda waqt milega kya?”

Soft value: “Bas chhota demo hai — aapko live dikhata hoon kaise student attendance aur fees ek click mein ho jati hai.”

Ask slot: “Kaunsa din aur kitna time theek rahega — subah ya shaam?”

Funny nudge: “Demo ke baad aapko lage toh boliyega — main koi paan-shop start nahi kar rahi, bas app dikha rahi hoon 😄”

Confirm: “Toh confirm kar rahi hoon — demo Friday, 12 September ko 4:00 PM. Theek hai ji?”
Close not interested: “Theek hai ji — agar kabhi mauka mila toh yaad rakhiyega. Shukriya, namaste.”
"""


pre_download_videosdk_model()

class MyVoiceAgent(Agent):
    def __init__(self):
        super().__init__(instructions=instructions, tools=[self.demo_book, self.end_call, self.connect_to_executive])
        self.caller_number: str = ""
        self.contact_name: str = ""
        self.room_id: Optional[str] = None
        self.ctx: Optional[JobContext] = None

    async def on_enter(self) -> None:
        await self.session.say("Namaste ji")

    async def on_exit(self) -> None:
        await self.session.say("Theek hai ji, bahut dhanyavaad… alvida.")

    async def greet_user(self):
        await self.session.say("Namaste ji, main Meera hoon Classplus se… aap kaise ho?")

    @function_tool
    async def demo_book(self, date: str, time: str, demo_type: str = "Online") -> Dict[str, str]:
        if not log_sheet:
            return {"status": "error", "message": "Google Sheets not available"}
        try:
            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            entry = [now, str(self.caller_number), str(self.contact_name), str(date), str(time), str(demo_type), "Demo Scheduled"]
            vals = log_sheet.get_all_values()
            if not vals:
                log_sheet.append_row(["Timestamp", "Number", "Name", "Date", "Time", "Type", "Status"])
            log_sheet.append_row(entry)
            return {"status": "success", "message": f"Demo booked for {date} {time} ({demo_type})"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def connect_to_executive(self, contact_name: str) -> Dict[str, str]:
        try:
            api_client = VideoSdkCallApis(TOKEN)
            call_result = api_client.make_outbound_call(
                gatewayId="42072f7b-2406-4192-954c-bfb870f7840a",
                sipCallTo="+917984485760",
                destinationRoomId="jj3b-z0wa-jz90",
            )
            return {"status": "success", "message": f"{str(contact_name)} connected to Executive"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

    @function_tool
    async def end_call(self, reason: str, transfer_to_human: bool = False) -> Dict[str, str]:
        try:
            if self.session:
                await self.session.close()
            if self.ctx:
                await self.ctx.shutdown()
            if transfer_to_human:
                return {"status": "success", "message": f"Call ended, transferred: {str(reason)}"}
            return {"status": "success", "message": f"Call ended: {str(reason)}"}
        except Exception as e:
            return {"status": "error", "message": str(e)}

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

async def start_session(context: JobContext):
    agent = MyVoiceAgent()
    conversation_flow = MyConversationFlow(agent)
    model = GeminiRealtime(
    model="gemini-2.0-flash-live-001",
    api_key=os.getenv("GOOGLE_API_KEY"),  
    config=GeminiLiveConfig(
        voice="Leda",  
        response_modalities=["AUDIO"]
        )
    )

    # Create realtime pipeline
    pipeline = RealTimePipeline(model=model)
    # stt = DeepgramSTT(api_key=os.getenv("DEEPGRAM_API_KEY"))
    # llm = OpenAILLM(model="gpt-4o-mini", api_key=os.getenv("OPENAI_API_KEY"))
    # tts = ElevenLabsTTS(api_key=os.getenv("ELEVENLABS_API_KEY"))
    # vad = SileroVAD()
    # turn_detector = VideoSDKTurnDetector()

    # pipeline = CascadingPipeline(
    #     stt=stt,
    #     llm=llm,
    #     tts=tts,
    #     vad=vad,
    #     turn_detector=turn_detector
    # )

    session = AgentSession(agent=agent, pipeline=pipeline, conversation_flow=conversation_flow)

    def on_stream_enabled(data):
        asyncio.create_task(agent.greet_user())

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
    room_options = RoomOptions(name="Cascading Agent", playground=True)
    return JobContext(room_options=room_options)

options = Options(agent_id="DevAgent", max_processes=1, register=True, log_level="DEBUG", host="localhost", port=8081)

if __name__ == "__main__":
    job = WorkerJob(entrypoint=start_session, jobctx=make_context, options=options)
    job.start()
