import time,requests
class NiFiError(Exception):
    def __init__(self,message,status_code=None): super().__init__(message); self.status_code=status_code
class NiFiClient:
    def __init__(self,cfg):
        self.base=cfg["url"].rstrip("/")
        if not self.base.endswith("/nifi-api"): self.base+="/nifi-api"
        self.username=cfg.get("username",""); self.password=cfg.get("password","")
        self.verify=cfg.get("verify_ssl",True); self.timeout=int(cfg.get("timeout",20))
        self.token=None; self.expiry=0; self.session=requests.Session()
    def auth(self):
        if self.token and time.time()<self.expiry: return
        if not self.username or not self.password: raise NiFiError("Missing NiFi credentials")
        try:
            r=self.session.post(self.base+"/access/token",data={"username":self.username,"password":self.password},headers={"Content-Type":"application/x-www-form-urlencoded"},verify=self.verify,timeout=self.timeout)
            r.raise_for_status(); self.token=r.text.strip(); self.expiry=time.time()+480
        except requests.RequestException as e: raise NiFiError("NiFi authentication failed: "+str(e),getattr(e.response,"status_code",None))
    def request(self,method,path,**kwargs):
        self.auth(); headers=kwargs.pop("headers",{}); headers.update({"Authorization":"Bearer "+self.token,"Accept":"application/json"})
        try:
            r=self.session.request(method,self.base+path,headers=headers,verify=self.verify,timeout=self.timeout,**kwargs)
            if r.status_code==401:
                self.token=None; self.auth(); headers["Authorization"]="Bearer "+self.token
                r=self.session.request(method,self.base+path,headers=headers,verify=self.verify,timeout=self.timeout,**kwargs)
            r.raise_for_status()
            return r.json() if r.content and "json" in r.headers.get("Content-Type","") else ({"text":r.text} if r.content else {})
        except requests.RequestException as e:
            detail=(e.response.text or "")[:800] if getattr(e,"response",None) is not None else ""
            raise NiFiError(f"{method} {path}: {e} {detail}",getattr(e.response,"status_code",None))
    def get(self,path,**kw): return self.request("GET",path,**kw)
    def post(self,path,**kw): return self.request("POST",path,**kw)
    def put(self,path,**kw): return self.request("PUT",path,**kw)
