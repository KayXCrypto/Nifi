def num(v):
    try: return float(str(v).replace(",","").split()[0])
    except (ValueError,TypeError,IndexError): return 0.0
def analyze_connections(items):
    out=[]
    for q in items:
        if q.get("statusError"):
            out.append({"level":"warning","connection":q["id"],"message":"Không lấy được trạng thái: "+q["statusError"]}); continue
        count=num(q.get("queuedCount")); size=num(q.get("queuedSize"))
        pct=max(num(q.get("percentUseCount")),num(q.get("percentUseBytes")))
        if pct>=95: level,msg="critical","Queue gần/chạm Back Pressure"
        elif pct>=80: level,msg="warning","Queue sử dụng từ 80% ngưỡng Back Pressure"
        elif count>0: level,msg="info","Queue có FlowFile; cần so sánh nhiều mẫu"
        else: continue
        out.append({"level":level,"connection":q["id"],"name":q.get("name"),"queuedCount":int(count),"queuedSize":int(size),"percent":pct,"message":msg})
    return out
