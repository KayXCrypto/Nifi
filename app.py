import os, json
from pathlib import Path
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from nifi_client import NiFiClient, NiFiError
from analyzer import analyze_connections
BASE=Path(__file__).resolve().parent
app=FastAPI(title="NiFi Control Center",version="0.1.0")
app.mount("/static",StaticFiles(directory=BASE/"static"),name="static")
def configs():
    try: return {x["id"]:x for x in json.loads(os.getenv("NIFI_INSTANCES_JSON","[]"))}
    except (ValueError,KeyError) as e: raise RuntimeError("Invalid NIFI_INSTANCES_JSON") from e
def client(i):
    cfg=configs().get(i)
    if not cfg: raise HTTPException(404,"Unknown NiFi instance")
    return NiFiClient(cfg)
@app.get("/")
def index(): return FileResponse(BASE/"static"/"index.html")
@app.get("/api/instances")
def instances(): return [{"id":x["id"],"name":x.get("name",x["id"]),"version":x.get("version","auto")} for x in configs().values()]
@app.get("/api/{iid}/overview")
def overview(iid):
    try:
        c=client(iid); flow=c.get("/flow/status").get("controllerStatus",{})
        root=c.get("/flow/process-groups/root").get("processGroupFlow",{}).get("flow",{})
        return {"controller":flow,"processor_count":len(root.get("processors",[])),"connection_count":len(root.get("connections",[]))}
    except NiFiError as e: raise HTTPException(e.status_code or 502,str(e))
@app.get("/api/{iid}/queues")
def queues(iid):
    try:
        c=client(iid); root=c.get("/flow/process-groups/root").get("processGroupFlow",{}).get("flow",{})
        rows=[]
        for x in root.get("connections",[]):
            comp=x.get("component",{}); cid=x.get("id") or comp.get("id")
            if not cid: continue
            try: snap=c.get(f"/flow/connections/{cid}/status").get("connectionStatus",{}).get("aggregateSnapshot",{})
            except NiFiError as e: snap={"statusError":str(e)}
            rows.append({"id":cid,"name":comp.get("name") or cid,"source":comp.get("source",{}).get("name"),"destination":comp.get("destination",{}).get("name"),**snap})
        return {"items":rows,"analysis":analyze_connections(rows)}
    except NiFiError as e: raise HTTPException(e.status_code or 502,str(e))
@app.get("/api/{iid}/processors")
def processors(iid):
    try:
        root=client(iid).get("/flow/process-groups/root").get("processGroupFlow",{}).get("flow",{})
        return {"items":root.get("processors",[])}
    except NiFiError as e: raise HTTPException(e.status_code or 502,str(e))
class StateChange(BaseModel): state:str
@app.put("/api/{iid}/processors/{pid}/state")
def set_state(iid,pid,b:StateChange):
    if b.state not in ("RUNNING","STOPPED"): raise HTTPException(400,"Invalid state")
    try:
        c=client(iid); entity=c.get(f"/processors/{pid}")
        return c.put(f"/processors/{pid}/run-status",json={"revision":entity.get("revision",{}),"state":b.state,"disconnectedNodeAcknowledged":False})
    except NiFiError as e: raise HTTPException(e.status_code or 502,str(e))
@app.post("/api/{iid}/queues/{cid}/drop")
def drop(iid,cid):
    try: return client(iid).post(f"/flowfile-queues/{cid}/drop-requests")
    except NiFiError as e: raise HTTPException(e.status_code or 502,str(e))
@app.get("/api/{iid}/bulletins")
def bulletins(iid):
    try: return client(iid).get("/flow/bulletin-board")
    except NiFiError as e: raise HTTPException(e.status_code or 502,str(e))
