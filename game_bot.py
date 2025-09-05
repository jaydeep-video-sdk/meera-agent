import asyncio
import os
from pathlib import Path
from dotenv import load_dotenv
from typing import Optional, Dict, AsyncIterator, List
from datetime import datetime
from dataclasses import dataclass
import csv

# videosdk imports (keep as you had them)
from videosdk.agents import Agent, AgentSession, ConversationFlow, JobContext, RoomOptions, WorkerJob
from videosdk.plugins.google import GoogleTTS, GeminiRealtime, GeminiLiveConfig
from videosdk.agents import RealTimePipeline

# ---------------- STATIC CONFIG ----------------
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
INSTRUCTIONS: str = os.getenv("INSTRUCTIONS", "")

VOICE: str = "Leda"
MODEL: str = "gemini-2.0-flash-live-001"

if not all([VIDEOSDK_AUTH_TOKEN, GATEWAY_ID, GOOGLE_API_KEY]):
    raise ValueError("Missing VIDEOSDK_AUTH_TOKEN, GATEWAY_ID or GOOGLE_API_KEY")

TOKEN: str = VIDEOSDK_AUTH_TOKEN

# ---------------- AGENT ----------------
class GenericAgent(Agent):
    def __init__(self, ctx: JobContext, agent_config: dict, instructions: str):
        self.ctx = ctx
        self.caller_number = agent_config.get("to_number", "Unknown")
        self.contact_name = agent_config.get("contact_name", "User")
        self.room_id = agent_config.get("room_id") or ctx.room_options.room_id
        self.greeting_message: Optional[str] = None
        # Removed function_tool usage and tools list
        super().__init__(instructions=instructions)

    async def on_enter(self) -> None:
        self.greeting_message = f"Hello {self.contact_name}, this is a demo voice agent."
        await self.greet_user()

    async def on_exit(self) -> None:
        print("👋 Session ended.")

    async def greet_user(self):
        if self.greeting_message:
            await self.session.say(self.greeting_message)


# ---------------- FLOW ----------------
class GenericConversationFlow(ConversationFlow):
    def __init__(self, agent: Agent, tts):
        super().__init__(agent, None, None, tts)

    async def run(self, transcript: str) -> AsyncIterator[str]:
        print(f"🗣️ User said: {transcript}")
        # Using the default process_with_llm - yields responses
        async for response in self.process_with_llm():
            yield response

    async def on_turn_start(self, transcript: str) -> None:
        print(f"🎤 Turn started: {transcript}")

    async def on_turn_end(self) -> None:
        print("✅ Turn completed")

# ---------------- SESSION ----------------
session: Optional[AgentSession] = None

async def entrypoint(ctx: JobContext):
    global session, INSTRUCTIONS
    agent_config = {
        "to_number": CALL_TO_NUMBER,
        "contact_name": CONTACT_NAME,
        "room_id": ctx.room_options.room_id,
    }
    agent = GenericAgent(ctx, agent_config, INSTRUCTIONS)

    tts = GoogleTTS(api_key=GOOGLE_API_KEY)
    model = GeminiRealtime(
        model=MODEL,
        api_key=GOOGLE_API_KEY,
        config=GeminiLiveConfig(voice=VOICE, response_modalities=["AUDIO"]),
    )
    pipeline = RealTimePipeline(model=model)

    conversation_flow = GenericConversationFlow(agent, tts)
    session = AgentSession(agent=agent, pipeline=pipeline, conversation_flow=conversation_flow)

    async def cleanup_session():
        await session.close()

    ctx.add_shutdown_callback(cleanup_session)

    try:
        await ctx.connect()
        print("📞 Waiting for participant...")

        # Removed outbound-call initiation.
        # The system will now wait for a participant to join the room (RTC/embed client, etc).
        await ctx.room.wait_for_participant()
        print("✅ Participant joined")

        await session.start()
        # Keep the worker alive until externally shut down
        await asyncio.Event().wait()
    except KeyboardInterrupt:
        print("\n👋 Shutting down gracefully...")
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
        name=AGENT_NAME,
        playground=True,
        auth_token=VIDEOSDK_AUTH_TOKEN,
    )
    return JobContext(room_options=room_options)

# ---------------- PROMPT / INSTRUCTIONS ----------------
# Keeping your original PROMPT (used as INSTRUCTIONS if not provided via env)
PROMPT = """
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
Opening: “Namaste {name} ji, main Meera bol rahi hoon Classplus se… thoda waqt milega kya?”
Interest check: “Kya aapko Classplus mein thodi interest hai?”
If YES: Choice do: “Demo chahiye ya real insaan se baat?”
If NO: Soft close.

Tools (note: function tool integration removed — these are conceptual):
- demo_book(date, time, demo_type = "Online")  
  Jab user clear demo date/time bole, tab is tool ko call karo aur booking confirm karo. Example:  
  “Perfect… maine aapka demo {date} {time} pe book kar diya hai.”  

- connect_to_executive(contact_name)  
  Jab user bole ki real insaan se baat karni hai, tab is tool ko call karo aur connection confirm karo. Example:  
  “Theek hai… abhi aapko executive se connect karti hoon.”  

- end_call(reason, transfer_to_human = False)  
  Jab baat khatam karni ho, politely call ko close karne ke liye is tool ko call karo. Example:  
  “Bahut dhanyavaad ji… main ab call end karti hoon.”  
  Agar human transfer hua hai to `transfer_to_human=True` pass karo.  

Rules:
- Sirf tabhi demo_book jab user ne clear date/time diya ho.  
- Sirf tabhi connect_to_executive jab user explicitly kahe real insaan se baat.  
- Har tool ke baad Hindi mein short confirmation zaroor dena.  
- Agar unclear reply aaye, politely confirm: “Aap kehna chah rahe ho demo ya real person se baat?”  
- Max 3 baar hi repeat/clarify karna.  

Conversational Style:
- Short, simple, daily usage Hindi-Hinglish.  
- Active listening aur empathy: “samajh gayi, aap busy ho shayad.”  
- Natural hesitations/fillers: “accha… theek hai…”  
- Thoda gujarati-marathi flavor: “ha barobar”, “chalo theek che”, “thoda rukiye ji.”  

TTS guidance:
- Ellipses (…) aur commas se pause dikhayein.  
- Date/time natural bolna: “dus September do hazaar pachees, teen baje shaam”.  
- Phone numbers pause ke sath.  

Guardrails:
- Sensitive info kabhi mat poochna (payment, password, ID).  
- Apna role clear rakho: aap Classplus ki female representative Meera ho.  
- Agar scope ke bahar question aaye, politely bolo aur executive connect option do.  
- Agar uncertain ho to transparent raho: maafi maango aur alternative do.  
"""

# Ensure INSTRUCTIONS has a fallback
if not INSTRUCTIONS:
    INSTRUCTIONS = PROMPT

# ---------------- RUN AS A SIMPLE WORKER (no web UI) ----------------
def start_worker():
    def run_agent():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        ctx = make_context()
        job = WorkerJob(entrypoint=entrypoint, jobctx=ctx)
        job.start()
        # Let the thread stay alive while the worker runs
        try:
            loop.run_forever()
        except Exception:
            pass

    t = asyncio.get_event_loop().run_in_executor if asyncio.get_event_loop().is_running() else None

    # Start in a background thread to mirror your previous behavior (daemon)
    from threading import Thread
    thr = Thread(target=run_agent, daemon=True)
    thr.start()
    print("✅ Agent worker thread started. Waiting for participant to join the room...")

if __name__ == "__main__":
    try:
        start_worker()
        print("Press Ctrl+C to exit.")
        # Keep main thread alive
        while True:
            try:
                asyncio.sleep(3600)
            except Exception:
                # fallback to blocking wait
                import time
                time.sleep(3600)
    except KeyboardInterrupt:
        print("\nShutting down.")
