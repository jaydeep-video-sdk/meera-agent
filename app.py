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
from videosdk.plugins.openai import OpenAILLM
from videosdk.plugins.deepgram import DeepgramSTT
from videosdk.plugins.elevenlabs import ElevenLabsTTS
from videosdk.plugins.silero import SileroVAD
from videosdk.plugins.turn_detector import VideoSDKTurnDetector, pre_download_videosdk_model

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

instructions = """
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
            Choice do: “Wah… accha laga sunnke. Aapko demo schedule karna hai ya real insaan se baat karni hai? Agar demo chahiye to bas bolo ‘haan demo YYYY-MM-DD HH:MM’. Agar real person chahiye to bolo ‘haan real person’.”

            If demo slot diya:
            Call demo_book(date, time, demo_type). Confirm karo: “Perfect… maine aapka demo YYYY-MM-DD HH:MM pe book kar diya hai. Kuch aur madad karu?”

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

pre_download_videosdk_model()

class MyVoiceAgent(Agent):
    def __init__(self):
        super().__init__(instructions=instructions, tools=[self.demo_book, self.end_call, self.connect_to_executive])
        self.caller_number: str = ""
        self.contact_name: str = ""
        self.room_id: Optional[str] = None
        self.ctx: Optional[JobContext] = None

    async def on_enter(self) -> None:
        await self.session.say("Namaste ji, main Meera bol rahi hoon Classplus se… thoda waqt milega kya?")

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
            dest_room = self.room_id if isinstance(self.room_id, str) else None
            call_result = api_client.make_outbound_call(
                gatewayId=str(GATEWAY_ID or ""),
                sipCallTo=str(EXECUTIVE_NUMBER or ""),
                destinationRoomId=dest_room,
            )
            if isinstance(call_result, OutboundCallResponse):
                await self.end_call(reason="Executive connected", transfer_to_human=True)
                return {"status": "success", "message": f"{str(contact_name)} connected to Executive", "room_id": str(dest_room) if dest_room else ""}
            return {"status": "error", "message": "Failed to connect with Executive"}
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
    stt = DeepgramSTT(api_key=os.getenv("DEEPGRAM_API_KEY"))
    llm = OpenAILLM(model="gpt-4o-mini", api_key=os.getenv("OPENAI_API_KEY"))
    tts = ElevenLabsTTS(api_key=os.getenv("ELEVENLABS_API_KEY"))
    vad = SileroVAD()
    turn_detector = VideoSDKTurnDetector()
    agent = MyVoiceAgent()
    conversation_flow = MyConversationFlow(agent)
    pipeline = CascadingPipeline(stt=stt, llm=llm, tts=tts, vad=vad, turn_detector=turn_detector)
    session = AgentSession(agent=agent, pipeline=pipeline, conversation_flow=conversation_flow)

    def on_stream_enabled(data):
        asyncio.create_task(agent.greet_user())

    global_event_emitter.on("AUDIO_STREAM_ENABLED", on_stream_enabled)

    agent.ctx = context
    try:
        await context.connect()
        await session.start()
        agent.room_id = getattr(session, "room_id", None)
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
