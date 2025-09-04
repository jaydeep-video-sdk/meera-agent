---
title: AI Agent Telephony
hide_title: false
hide_table_of_contents: false
description: "Connect AI agents to phone calls using VideoSDK's telephony infrastructure"
pagination_label: "VideoSDK AI Agent Telephony"
keywords:
  - AI Agent
  - VideoSDK Telephony
  - SIP
  - Phone Calls
  - Call Routing
sidebar_label: Agent Telephony 
slug: agent-telephony
---
import Step from '@site/src/components/Step'
import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# AI Agent Telephony

Connect your AI agents to phone calls through VideoSDK's telephony infrastructure. Route inbound and outbound calls directly to AI agents with automatic deployment and real-time voice processing.

## How It Works

VideoSDK's telephony system creates a seamless bridge between phone calls and AI agents:

1. **Phone Call Initiated**: User dials your configured phone number or you initiate an outbound call
2. **Automatic Routing**: VideoSDK's routing engine matches the call to your configured rules
3. **Dynamic Room Creation**: A VideoSDK room is automatically created for the call session
4. **Agent Deployment**: Your AI agent is dispatched and joins the room to handle the call
5. **Real-time Processing**: Voice flows between caller and agent through VideoSDK's infrastructure

---

## Agent Integration

### Self-Hosted Agents

For agents running on your infrastructure, register them with VideoSDK for automatic call routing.

**Basic Self-Hosted Setup:**
```python
from videosdk.agents import WorkerJob, Options

# Configure your agent with unique ID and registration
options = Options(
    agent_id="MyTelephonyAgent",  # Must match routing rule configuration
    max_processes=10,            # Concurrent calls to handle
    register=True,               # Register with VideoSDK for routing
    host="localhost",
    port=8081,
)

# Start the agent worker
job = WorkerJob(entrypoint=start_session, jobctx=make_context, options=options)
job.start()
```

**Key Points:**
- `agent_id` links your agent to routing rules
- `register=True` enables automatic call routing
- Agent automatically receives call context when routed

### Cloud Agents

For agents deployed on VideoSDK Cloud, they automatically receive room connection details.

**Cloud Agent Environment:**
```python
import os

async def start_cloud_session(context):
    # Cloud agents automatically receive these environment variables:
    room_id = os.getenv("VIDEOSDK_ROOM_ID")    # Room to join for this call
    token = os.getenv("VIDEOSDK_TOKEN")        # Authentication token
    
    # Your agent logic here...
    await context.connect()
```

**Deployment ID:** Cloud deployments receive a unique ID (e.g., `deployment_abc123`) used in routing rules.

---

## Telephony Configuration

### Inbound Call Setup

<div className="heading-toc-only">
#### 1. Create Inbound Gateway
</div>
<Step number={1} title="Create Inbound Gateway">

Set up a gateway to receive incoming calls with phone numbers:

```bash
curl -X POST "https://api.videosdk.live/v2/sip/inbound-gateways" \
  -H "Authorization: Bearer $VIDEOSDK_AUTH_TOKEN" \
  -d '{
    "name": "AI Agent Gateway",
    "numbers": ["+14150001111"]
  }'
```

**Response:** `gateway_in_123456789`

</Step>

<div className="heading-toc-only">
#### 2. Configure Call Routing
</div>
<Step number={2} title="Configure Call Routing">

Create routing rules that connect incoming calls to your agents:

<Tabs
defaultValue="Self-Hosted"
groupId={"routing-type"}
values={[{label: 'Self-Hosted Agent', value: 'Self-Hosted'},{label: 'Cloud Agent', value: 'Cloud'}]}>

<TabItem value="Self-Hosted">

```bash
curl -X POST "https://api.videosdk.live/v2/sip/routing-rules" \
  -H "Authorization: Bearer $VIDEOSDK_AUTH_TOKEN" \
  -d '{
    "gatewayId": "gateway_in_123456789",
    "name": "Support Agent Route",
    "numbers": ["+14150001111"],
    "dispatch": {
      "room": {
        "type": "dynamic",
        "prefix": "support"
      },
      "agent": {
        "type": "self",
        "id": "MyTelephonyAgent"
      }
    }
  }'
```

**Flow:**
1. Call comes to `+14150001111`
2. VideoSDK creates room `support-xyz123`
3. Agent with ID `MyTelephonyAgent` is dispatched to room
4. Caller audio is routed to the room

</TabItem>

<TabItem value="Cloud">

```bash
curl -X POST "https://api.videosdk.live/v2/sip/routing-rules" \
  -H "Authorization: Bearer $VIDEOSDK_AUTH_TOKEN" \
  -d '{
    "gatewayId": "gateway_in_123456789",
    "name": "Cloud Support Route", 
    "numbers": ["+14150001111"],
    "dispatch": {
      "room": {
        "type": "dynamic",
        "prefix": "support"
      },
      "agent": {
        "type": "cloud",
        "id": "deployment_abc123"
      }
    }
  }'
```

**Flow:**
1. Call comes to `+14150001111`
2. VideoSDK creates room `support-xyz123`
3. Cloud deployment `deployment_abc123` is launched with room details
4. Agent joins room and handles the call

</TabItem>

</Tabs>

</Step>

### Outbound Call Setup

<div className="heading-toc-only">
#### 1. Create Outbound Gateway
</div>
<Step number={3} title="Create Outbound Gateway">

Configure gateway for making outbound calls:

```bash
curl -X POST "https://api.videosdk.live/v2/sip/outbound-gateways" \
  -H "Authorization: Bearer $VIDEOSDK_AUTH_TOKEN" \
  -d '{
    "name": "Outbound AI Gateway",
    "caller_id": "+14150001111"
  }'
```

</Step>

<div className="heading-toc-only">
#### 2. Configure Outbound Routing  
</div>
<Step number={4} title="Configure Outbound Routing">

Set up routing for outbound calls:

```bash
curl -X POST "https://api.videosdk.live/v2/sip/routing-rules" \
  -H "Authorization: Bearer $VIDEOSDK_AUTH_TOKEN" \
  -d '{
    "gatewayId": "gateway_out_987654321",
    "name": "Outbound Agent Route",
    "dispatch": {
      "room": {
        "type": "dynamic", 
        "prefix": "outbound"
      },
      "agent": {
        "type": "self",
        "id": "MyTelephonyAgent"
      }
    }
  }'
```

</Step>

<div className="heading-toc-only">
#### 3. Make Outbound Calls
</div>
<Step number={5} title="Make Outbound Calls">

Initiate calls programmatically:

```bash
curl -X POST "https://api.videosdk.live/v2/sip/call" \
  -H "Authorization: Bearer $VIDEOSDK_AUTH_TOKEN" \
  -d '{
    "to": "+15551234567",
    "from": "+14150001111", 
    "gatewayId": "gateway_out_987654321"
  }'
```

**Outbound Flow:**
1. API call triggers outbound call to `+15551234567`
2. VideoSDK creates room `outbound-xyz789`
3. Agent `MyTelephonyAgent` is dispatched to room
4. When user answers, they're connected to the waiting agent

</Step>

---

## Call Flow Examples

### Inbound Call Flow

```mermaid
sequenceDiagram
    participant Caller
    participant VideoSDK
    participant Agent

    Caller->>VideoSDK: Dials +14150001111
    VideoSDK->>VideoSDK: Creates room support-abc123
    VideoSDK->>Agent: Dispatches MyTelephonyAgent to room
    Agent->>VideoSDK: Joins room support-abc123
    VideoSDK->>Caller: Connects audio to room
    Agent->>Caller: "Hello! How can I help?"
    Caller->>Agent: Voice conversation
```

### Outbound Call Flow

```mermaid
sequenceDiagram
    participant System
    participant VideoSDK
    participant Agent
    participant User

    System->>VideoSDK: POST /v2/sip/call
    VideoSDK->>VideoSDK: Creates room outbound-xyz789
    VideoSDK->>Agent: Dispatches agent to room
    Agent->>VideoSDK: Joins room, waits for connection
    VideoSDK->>User: Initiates call to +15551234567
    User->>VideoSDK: Answers phone
    VideoSDK->>VideoSDK: Connects user audio to room
    Agent->>User: "Hi! I'm calling about..."
```

---

## Integration Patterns

### Basic Agent Registration

**Minimal agent setup for telephony:**

```python
import asyncio
from videosdk.agents import Agent, AgentSession, WorkerJob, JobContext, Options

class TelephonyAgent(Agent):
    def __init__(self):
        super().__init__(instructions="You are a helpful phone assistant.")

    async def on_enter(self):
        await self.session.say("Hello! Thank you for calling.")

async def start_session(context: JobContext):
    agent = TelephonyAgent()
    # Configure your pipeline (STT, LLM, TTS) - see agent docs
    session = AgentSession(agent=agent, pipeline=your_pipeline)
    
    await context.connect()
    await session.start()
    await asyncio.Event().wait()

# Register agent for telephony routing
options = Options(
    agent_id="TelephonyAgent",
    register=True,
    max_processes=5
)

job = WorkerJob(entrypoint=start_session, jobctx=make_context, options=options)
job.start()
```

### Advanced Call Handling

**Handle call metadata and routing context:**

```python
class AdvancedTelephonyAgent(Agent):
    def __init__(self, call_context=None):
        super().__init__(instructions="Advanced phone assistant")
        self.call_context = call_context or {}

    async def on_enter(self):
        # Access call information
        caller_number = self.call_context.get("from")  
        department = self.call_context.get("metadata", {}).get("department")
        
        if department == "sales":
            await self.session.say("Thank you for calling sales! How can I help you today?")
        elif department == "support":
            await self.session.say("Hi! I'm here to help with any technical issues.")
        else:
            await self.session.say("Hello! How can I assist you?")
```

---

## API Reference

### Key Concepts

**Gateways**: Configure inbound and outbound telephony endpoints
- **Inbound Gateways**: Handle incoming calls to your phone numbers
- **Outbound Gateways**: Enable making calls from your system

**Routing Rules**: Define how calls are connected to agents
- **Room Configuration**: Automatic room creation for each call
- **Agent Dispatch**: Route calls to self-hosted or cloud agents
- **Metadata**: Pass context information to agents

**Agent Integration**: Connect agents to telephony infrastructure
- **Self-hosted**: Agents register with `agent_id` for routing
- **Cloud**: Agents receive room connection details via environment variables

For complete API documentation, see:
- [Making Outbound Calls](https://docs.videosdk.live/telephony/managing-calls/making-outbound-calls)
- [Receiving Inbound Calls](https://docs.videosdk.live/telephony/managing-calls/receiving-inbound-calls)
- [Setting up Routing Rules](https://docs.videosdk.live/telephony/call-routing/setting-up-routing-rules)

---

## Best Practices

### Setup and Configuration
- **Use Dashboard for Initial Setup**: The [VideoSDK Dashboard](https://app.videosdk.live/telephony) provides an intuitive interface for gateway and routing rule configuration
- **API for Automation**: Use API endpoints for programmatic setup, CI/CD workflows, and dynamic configurations
- **Test with Simple Rules**: Start with basic routing rules before adding complex logic

### Agent Configuration
- Use descriptive `agent_id` values that match your routing logic
- Set `max_processes` based on expected concurrent call volume
- Enable registration (`register=True`) for self-hosted agents

### Call Routing
- Use dynamic room types for automatic room creation
- Add meaningful metadata for call analytics and routing decisions
- Configure different routing rules for various use cases (support, sales, etc.)

### Production Deployment
- Monitor agent health and call connection rates via the dashboard  
- Implement proper logging for call debugging
- Use load balancing for high-volume self-hosted deployments

### Error Handling
- Implement graceful fallbacks when agents are unavailable
- Add timeout handling for long-running calls
- Provide clear error messages for connection issues

---

## Troubleshooting

**Common Issues:**

- **Agent not receiving calls**: Verify `agent_id` matches routing rule exactly
- **Call connection fails**: Check gateway configuration and number provisioning  
- **Audio quality issues**: Verify AI service API keys and network connectivity

**Debugging Steps:**
1. Enable debug logging: `log_level="DEBUG"`
2. Test with simple routing rules first
3. Verify agent registration status in VideoSDK dashboard
4. Check webhook endpoints are accessible for outbound calls

---

For detailed agent development, see the [AI Agents documentation](https://docs.videosdk.live/ai_agents/). For deployment options, see [Self-Hosting](https://docs.videosdk.live/ai_agents/deployments/self-hosting/) and [Agent Cloud](https://docs.videosdk.live/ai_agents/deployments/agent-cloud) guides.
