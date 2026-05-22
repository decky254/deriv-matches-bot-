import asyncio
import json
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import websockets

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Global State Engine
state = {
    "bot_settings": {
        "is_running": False,
        "stake": 1.0,
        "cold_threshold": 18,
        "symbol": "R_100"
    },
    "analytics": {
        "digit_counts": {str(i): 0 for i in range(10)},
        "absences": {str(i): 0 for i in range(10)},
        "history": []
    },
    "logs": []
}

TICK_MEMORY = 50
DERIV_WS_URI = "wss://ws.derivws.com/websockets/v3?app_id=1089" # Replace with your dynamic AppID
API_TOKEN = "YOUR_DERIV_API_TOKEN" # Replace with your trading token

def log_message(text: str):
    """Utility to maintain short logs for the UI console"""
    state["logs"].append(text)
    if len(state["logs"]) > 15:
        state["logs"].pop(0)

async def deriv_execution_engine():
    """Background engine handling streaming analytics and execution decisions"""
    while True:
        try:
            log_message("Initializing engine link to Deriv cluster...")
            async with websockets.connect(DERIV_WS_URI) as deriv_ws:
                # 1. Authorize API connection
                await deriv_ws.send(json.dumps({"authorize": API_TOKEN}))
                auth_res = await deriv_ws.recv()
                auth_data = json.loads(auth_res)
                
                if "error" in auth_data:
                    log_message(f"Auth Error: {auth_data['error']['message']}")
                    await asyncio.sleep(10)
                    continue
                
                log_message(f"Secure handshake completed for: {auth_data['authorize']['email']}")
                
                # 2. Subscribe to Volatility Index
                current_symbol = state["bot_settings"]["symbol"]
                await deriv_ws.send(json.dumps({"ticks": current_symbol}))
                log_message(f"Subscribed to tick pipeline for {current_symbol}")

                trade_cooldown = False

                async for message in deriv_ws:
                    data = json.loads(message)
                    
                    # Handle symbol change requests mid-flight
                    if state["bot_settings"]["symbol"] != current_symbol:
                        break # Break loop to trigger a clean reconnect with new symbol

                    if "tick" in data:
                        price_str = str(data["tick"]["quote"])
                        last_digit = int(price_str[-1])
                        
                        # Process historical trends
                        hist = state["analytics"]["history"]
                        hist.append(last_digit)
                        if len(hist) > TICK_MEMORY:
                            hist.pop(0)
                        
                        # Process absences metrics
                        for d in range(10):
                            try:
                                distance = hist[::-1].index(d)
                                state["analytics"]["absences"][str(d)] = distance
                            except ValueError:
                                state["analytics"]["absences"][str(d)] = len(hist)

                        # Check triggers if bot is actively running
                        if state["bot_settings"]["is_running"] and len(hist) >= TICK_MEMORY:
                            absences = state["analytics"]["absences"]
                            coldest_digit = max(absences, key=absences.get)
                            misses = absences[coldest_digit]
                            threshold = state["bot_settings"]["cold_threshold"]

                            if misses >= threshold and not trade_cooldown:
                                log_message(f"Trigger hit! Digit {coldest_digit} absent for {misses} ticks. Routing entry...")
                                
                                buy_order = {
                                    "buy": 1,
                                    "price": state["bot_settings"]["stake"],
                                    "parameters": {
                                        "amount": state["bot_settings"]["stake"],
                                        "basis": "stake",
                                        "contract_type": "DIGITMATCH",
                                        "currency": "USD",
                                        "duration": 1,
                                        "duration_unit": "t",
                                        "barrier": str(coldest_digit),
                                        "symbol": current_symbol
                                    }
                                }
                                await deriv_ws.send(json.dumps(buy_order))
                                trade_cooldown = True # Block immediate multi-orders on the same tick

                    elif "buy" in data:
                        trade_cooldown = False # Reset entry lock
                        if "error" in data:
                            log_message(f"Execution Refused: {data['error']['message']}")
                        else:
                            log_message(f"Order filled! ID: {data['buy']['contract_id']} | Payout stake: ${data['buy']['price']}")

        except Exception as e:
            log_message(f"Network drop: {str(e)}. Re-establishing socket pipeline...")
            await asyncio.sleep(5)

@app.on_event("startup")
def startup_event():
    asyncio.create_task(deriv_execution_engine())

@app.websocket("/ws/stats")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        # Create a receiver task to listen for UI inputs independently from the transmitter loop
        async def receive_ui_commands():
            try:
                async for message in websocket.iter_text():
                    command = json.loads(message)
                    if "action" in command:
                        action = command["action"]
                        if action == "TOGGLE_BOT":
                            state["bot_settings"]["is_running"] = command["value"]
                            log_message(f"System Operational State -> {'ACTIVE' if command['value'] else 'PAUSED'}")
                        elif action == "UPDATE_STAKE":
                            state["bot_settings"]["stake"] = float(command["value"])
                            log_message(f"Execution Stake modified to: ${command['value']}")
                        elif action == "UPDATE_THRESHOLD":
                            state["bot_settings"]["cold_threshold"] = int(command["value"])
                            log_message(f"Absence trigger depth adjusted to: {command['value']} ticks")
            except Exception:
                pass

        asyncio.create_task(receive_ui_commands())

        # Main broadcasting transmitter
        while True:
            await websocket.send_json(state)
            await asyncio.sleep(0.4)
    except WebSocketDisconnect:
        pass

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
