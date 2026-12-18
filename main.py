"""Legacy entry point. Start with: uvicorn app:app --host 0.0.0.0 --port 8080"""
from app import app
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app,host="127.0.0.1",port=8080)
