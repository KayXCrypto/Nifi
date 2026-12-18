"""Safety replacement: automatic queue purge is intentionally disabled.
The previous loop submitted destructive Drop Requests every 30 seconds.
Use the Control Center UI and explicit operator confirmation instead.
"""
if __name__ == "__main__":
    print("Automatic Queue deletion is DISABLED.")
    print("Start UI: uvicorn app:app --host 0.0.0.0 --port 8080")
