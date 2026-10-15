import time

def echo(payload: dict) -> dict: return {"echo": payload}

def sleep(payload: dict) -> dict:
    seconds = float(payload.get("seconds", 0))
    if not 0 <= seconds <= 30: raise ValueError("seconds must be between 0 and 30")
    time.sleep(seconds)
    return {"slept_seconds": seconds}

HANDLERS = {"echo": echo, "sleep": sleep}
