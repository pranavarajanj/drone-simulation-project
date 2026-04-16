#!/usr/bin/env python3
"""
╔══════════════════════════════════════════════════════════════════════════╗
║  MASTER DRONE AI CONTROL SYSTEM — Backend v4.0                          ║
║  FastAPI + MySQL + JWT Auth + 13 Algorithms + Chatbot + Complaints       ║
║                                                                          ║
║  Run:  pip install fastapi uvicorn mysql-connector-python bcrypt httpx   ║
║        python backend_v4.py                                              ║
║  API:  http://localhost:8000   WS: ws://localhost:8000/ws                ║
╚══════════════════════════════════════════════════════════════════════════╝
"""
import asyncio, json, math, random, time, heapq, secrets, os, hashlib
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Depends, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

# ── Optional deps with graceful fallback ──────────────────────────────────
try:
    import mysql.connector
    from mysql.connector import Error as MySQLError
    MYSQL_OK = True
except ImportError:
    MYSQL_OK = False
    print("[WARN] mysql-connector-python not installed — using in-memory DB")

try:
    import bcrypt as _bcrypt
    BCRYPT_OK = True
except ImportError:
    BCRYPT_OK = False

try:
    import httpx
    HTTPX_OK = True
except ImportError:
    HTTPX_OK = False
    print("[WARN] httpx not installed — chatbot uses rule-based fallback")

# ═══════════════════════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════════════════════
MYSQL_CFG = {
    "host":     os.getenv("MYSQL_HOST", "localhost"),
    "port":     int(os.getenv("MYSQL_PORT", "3306")),
    "user":     os.getenv("MYSQL_USER", "root"),
    "password": os.getenv("MYSQL_PASS", "password"),
    "database": os.getenv("MYSQL_DB",   "master_drone"),
    "autocommit": True,
}
JWT_SECRET  = os.getenv("JWT_SECRET", secrets.token_hex(32))
JWT_EXPIRE  = int(os.getenv("JWT_EXPIRE_HOURS", "24"))
CLAUDE_KEY  = os.getenv("ANTHROPIC_API_KEY", "")
ALERT_INTERVAL = 90  # seconds (1.5 min)

# ═══════════════════════════════════════════════════════════════════════════
# DATABASE LAYER
# ═══════════════════════════════════════════════════════════════════════════
SQL_SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
  id INT AUTO_INCREMENT PRIMARY KEY,
  username VARCHAR(50) UNIQUE NOT NULL,
  password_hash VARCHAR(255) NOT NULL,
  email VARCHAR(100) UNIQUE NOT NULL,
  full_name VARCHAR(100) DEFAULT '',
  phone VARCHAR(20) DEFAULT '',
  department VARCHAR(100) DEFAULT '',
  role ENUM('admin','user') DEFAULT 'user',
  is_active BOOLEAN DEFAULT TRUE,
  avatar VARCHAR(10) DEFAULT '👤',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  last_login TIMESTAMP NULL
);
CREATE TABLE IF NOT EXISTS sessions (
  id INT AUTO_INCREMENT PRIMARY KEY,
  user_id INT NOT NULL,
  token VARCHAR(128) UNIQUE NOT NULL,
  expires_at TIMESTAMP NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS complaints (
  id INT AUTO_INCREMENT PRIMARY KEY,
  user_id INT NOT NULL,
  title VARCHAR(200) NOT NULL,
  description TEXT NOT NULL,
  type ENUM('fire','flood','accident','medical','security','infrastructure','other') NOT NULL,
  location VARCHAR(300) DEFAULT '',
  latitude DECIMAL(10,7) DEFAULT NULL,
  longitude DECIMAL(10,7) DEFAULT NULL,
  status ENUM('pending','acknowledged','in_progress','resolved','closed') DEFAULT 'pending',
  priority ENUM('low','medium','high','critical') DEFAULT 'medium',
  drone_dispatched BOOLEAN DEFAULT FALSE,
  drone_id VARCHAR(50) DEFAULT NULL,
  admin_notes TEXT DEFAULT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  FOREIGN KEY (user_id) REFERENCES users(id)
);
CREATE TABLE IF NOT EXISTS notifications (
  id INT AUTO_INCREMENT PRIMARY KEY,
  target_role ENUM('admin','user','all') DEFAULT 'admin',
  target_user_id INT DEFAULT NULL,
  type VARCHAR(50) NOT NULL,
  title VARCHAR(200) NOT NULL,
  message TEXT NOT NULL,
  complaint_id INT DEFAULT NULL,
  is_read BOOLEAN DEFAULT FALSE,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS chat_history (
  id INT AUTO_INCREMENT PRIMARY KEY,
  user_id INT NOT NULL,
  session_id VARCHAR(64) NOT NULL,
  role ENUM('user','assistant') NOT NULL,
  message TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY (user_id) REFERENCES users(id)
);
CREATE TABLE IF NOT EXISTS audit_log (
  id INT AUTO_INCREMENT PRIMARY KEY,
  user_id INT DEFAULT NULL,
  action VARCHAR(100) NOT NULL,
  details TEXT DEFAULT NULL,
  ip_address VARCHAR(50) DEFAULT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""

# ─── In-memory fallback ────────────────────────────────────────────────────
_mem: Dict[str, list] = {
    "users": [], "sessions": [], "complaints": [],
    "notifications": [], "chat_history": [], "audit_log": [],
}
_id_ctr: Dict[str, int] = {k: 0 for k in _mem}

def _mid(table: str) -> int:
    _id_ctr[table] += 1
    return _id_ctr[table]

class DB:
    """Thin wrapper: uses MySQL if available, else in-memory dict."""
    _conn = None

    @classmethod
    def connect(cls):
        if not MYSQL_OK:
            return False
        try:
            cls._conn = mysql.connector.connect(**MYSQL_CFG)
            cur = cls._conn.cursor()
            for stmt in SQL_SCHEMA.strip().split(";"):
                stmt = stmt.strip()
                if stmt:
                    cur.execute(stmt)
            cls._conn.commit()
            cur.close()
            print("[DB] MySQL connected & schema ready")
            return True
        except Exception as e:
            print(f"[DB] MySQL failed: {e} — using in-memory")
            cls._conn = None
            return False

    @classmethod
    def q(cls, sql: str, params: tuple = (), many: bool = False):
        if cls._conn:
            try:
                if not cls._conn.is_connected():
                    cls._conn.reconnect(attempts=3, delay=1)
                cur = cls._conn.cursor(dictionary=True)
                cur.execute(sql, params)
                if many:
                    rows = cur.fetchall()
                    cur.close()
                    return rows
                if sql.strip().upper().startswith("SELECT"):
                    row = cur.fetchone()
                    cur.close()
                    return row
                lid = cur.lastrowid
                cls._conn.commit()
                cur.close()
                return lid
            except Exception as e:
                print(f"[DB] query error: {e}")
                return None
        return None

    @classmethod
    def mem_insert(cls, table: str, row: dict) -> int:
        row["id"] = _mid(table)
        row.setdefault("created_at", datetime.now().isoformat())
        _mem[table].append(row)
        return row["id"]

    @classmethod
    def mem_find(cls, table: str, **kw):
        for r in _mem[table]:
            if all(r.get(k) == v for k, v in kw.items()):
                return dict(r)
        return None

    @classmethod
    def mem_filter(cls, table: str, **kw) -> list:
        return [dict(r) for r in _mem[table]
                if all(r.get(k) == v for k, v in kw.items())]

    @classmethod
    def mem_update(cls, table: str, row_id: int, **kw):
        for r in _mem[table]:
            if r.get("id") == row_id:
                r.update(kw)
                r["updated_at"] = datetime.now().isoformat()
                return True
        return False

# ═══════════════════════════════════════════════════════════════════════════
# AUTH UTILITIES
# ═══════════════════════════════════════════════════════════════════════════
def hash_pw(pw: str) -> str:
    if BCRYPT_OK:
        return _bcrypt.hashpw(pw.encode(), _bcrypt.gensalt()).decode()
    return hashlib.sha256((pw + JWT_SECRET).encode()).hexdigest()

def check_pw(pw: str, hashed: str) -> bool:
    if BCRYPT_OK:
        try:
            return _bcrypt.checkpw(pw.encode(), hashed.encode())
        except:
            return False
    return hashlib.sha256((pw + JWT_SECRET).encode()).hexdigest() == hashed

def make_token() -> str:
    return secrets.token_urlsafe(64)

def get_user_by_token(token: str) -> Optional[dict]:
    """Validate session token → return user dict or None."""
    now = datetime.now().isoformat()
    if DB._conn:
        sess = DB.q("SELECT * FROM sessions WHERE token=%s AND expires_at>%s", (token, now))
        if not sess:
            return None
        return DB.q("SELECT * FROM users WHERE id=%s AND is_active=1", (sess["user_id"],))
    sess = DB.mem_find("sessions", token=token)
    if not sess or sess.get("expires_at", "") < now:
        return None
    return DB.mem_find("users", id=sess["user_id"], is_active=True)

async def require_auth(request: Request) -> dict:
    token = request.headers.get("Authorization", "").replace("Bearer ", "")
    if not token:
        raise HTTPException(status_code=401, detail="Missing token")
    user = get_user_by_token(token)
    if not user:
        raise HTTPException(status_code=401, detail="Invalid or expired token")
    return user

async def require_admin(request: Request) -> dict:
    user = await require_auth(request)
    if user.get("role") != "admin":
        raise HTTPException(status_code=403, detail="Admin only")
    return user

def create_session(user_id: int) -> str:
    token = make_token()
    expires = (datetime.now() + timedelta(hours=JWT_EXPIRE)).isoformat()
    if DB._conn:
        DB.q("DELETE FROM sessions WHERE user_id=%s", (user_id,))
        DB.q("INSERT INTO sessions(user_id,token,expires_at) VALUES(%s,%s,%s)",
             (user_id, token, expires))
    else:
        _mem["sessions"] = [s for s in _mem["sessions"] if s.get("user_id") != user_id]
        DB.mem_insert("sessions", {"user_id": user_id, "token": token, "expires_at": expires})
    return token

def seed_defaults():
    """Create default admin and demo user if they don't exist."""
    defaults = [
        {"username":"admin","password":"admin123","email":"admin@masterdrone.ai",
         "full_name":"System Administrator","role":"admin","department":"Operations","avatar":"🛡️"},
        {"username":"user","password":"user123","email":"user@masterdrone.ai",
         "full_name":"Demo User","role":"user","department":"Campus Security","avatar":"👤"},
        {"username":"ravi","password":"ravi123","email":"ravi@example.com",
         "full_name":"Ravi Kumar","role":"user","department":"CSBS Block","avatar":"🧑"},
    ]
    for d in defaults:
        exists = (DB.q("SELECT id FROM users WHERE username=%s", (d["username"],))
                  if DB._conn else DB.mem_find("users", username=d["username"]))
        if not exists:
            row = {"username":d["username"],"password_hash":hash_pw(d["password"]),
                   "email":d["email"],"full_name":d["full_name"],"role":d["role"],
                   "department":d["department"],"avatar":d["avatar"],"is_active":True,"phone":""}
            if DB._conn:
                DB.q("INSERT INTO users(username,password_hash,email,full_name,role,department,avatar) "
                     "VALUES(%s,%s,%s,%s,%s,%s,%s)",
                     (row["username"],row["password_hash"],row["email"],row["full_name"],
                      row["role"],row["department"],row["avatar"]))
            else:
                DB.mem_insert("users", row)

# ═══════════════════════════════════════════════════════════════════════════
# DRONE ALGORITHMS  (all 13)
# ═══════════════════════════════════════════════════════════════════════════
class BatteryAlgo:
    def __init__(self): self.v=87.0; self.drain_total=0.0; self.temp=28.4
    def update(self, dt, emg):
        rate=0.005*(2.8 if emg else 1.0)
        self.v=max(0.0,self.v-rate*dt*100); self.drain_total+=rate*dt
        self.temp=max(24,min(45,self.temp+random.gauss(0,.03)))
        return {"level":round(self.v,2),"eta_min":round(self.v*.5),"temp_c":round(self.temp,1),
                "status":"CRITICAL" if self.v<15 else "LOW" if self.v<30 else "OK",
                "algo":"Linear Decrement B(t)=B₀−α·t"}

class PIDAlgo:
    def __init__(self,kp=1.2,ki=0.08,kd=0.4,sp=185.0):
        self.kp,self.ki,self.kd,self.sp=kp,ki,kd,sp; self.I=0.0; self.prev=0.0
    def compute(self,meas,dt=0.1):
        e=self.sp-meas; self.I=max(-20,min(20,self.I+e*dt)); d=(e-self.prev)/max(dt,1e-9)
        self.prev=e; out=self.kp*e+self.ki*self.I+self.kd*d
        return {"error":round(e,4),"output":round(out,4),"P":round(self.kp*e,4),
                "I":round(self.ki*self.I,4),"D":round(self.kd*d,4),"algo":"PID u=Kp·e+Ki·∫e+Kd·ė"}

class KalmanAlgo:
    def __init__(self): self.x=185.0; self.P=1.0; self.Q=0.01; self.R=0.5; self.K=0.0; self.n=0
    def update(self,z):
        self.P+=self.Q; self.K=self.P/(self.P+self.R)
        self.x+=self.K*(z-self.x); self.P=(1-self.K)*self.P; self.n+=1
        return {"x":round(self.x,3),"P":round(self.P,5),"K":round(self.K,4),"updates":self.n,"algo":"Kalman x̂=x̂⁻+K(z−Hx̂⁻)"}

NODES = {"hangar":(11.0203,76.9598),"admin":(11.0196,76.9538),"csbs":(11.0153,76.9568),
         "eee":(11.0173,76.9583),"ai_ds":(11.0148,76.9543),"ground":(11.0168,76.9558)}
GRAPH = {"hangar":[("admin",0.008),("eee",0.007)],"admin":[("hangar",0.008),("csbs",0.010),("ground",0.006)],
         "csbs":[("ground",0.003),("eee",0.005)],"eee":[("hangar",0.007),("csbs",0.005)],
         "ai_ds":[("csbs",0.004),("ground",0.003)],"ground":[("csbs",0.003),("eee",0.004),("admin",0.006)]}

class AStarAlgo:
    def find(self, start="hangar", goal="csbs"):
        def h(a,b): ax,ay=NODES[a];bx,by=NODES[b]; return math.hypot(ax-bx,ay-by)
        open_set=[(0.0,start)]; g={start:0.0}; came={}; exp=0
        while open_set:
            _,cur=heapq.heappop(open_set); exp+=1
            if cur==goal:
                path=[]; nd=cur
                while nd in came: path.append(nd); nd=came[nd]
                path.append(start); path.reverse()
                return {"path":path,"dist_m":round(g[goal]*111000,1),"explored":exp,"algo":"A* f=g+h"}
            for nb,w in GRAPH.get(cur,[]):
                ng=g[cur]+w
                if ng<g.get(nb,1e18): g[nb]=ng; came[nb]=cur; heapq.heappush(open_set,(ng+h(nb,goal),nb))
        return {"path":[],"dist_m":0,"explored":exp}

class DijkstraAlgo:
    def find(self, start="hangar", end="csbs"):
        dist={n:1e18 for n in NODES}; dist[start]=0.0; pq=[(0.0,start)]; vis=set(); prev={}
        while pq:
            d,u=heapq.heappop(pq)
            if u in vis: continue
            vis.add(u)
            for v,w in GRAPH.get(u,[]):
                if dist[u]+w<dist[v]: dist[v]=dist[u]+w; prev[v]=u; heapq.heappush(pq,(dist[v],v))
        path=[]; u=end
        while u in prev: path.append(u); u=prev[u]
        path.append(start); path.reverse()
        return {"path":path,"dist_m":round(dist.get(end,0)*111000,1),"visited":len(vis),"algo":"Dijkstra uniform-cost"}

class SLAMAlgo:
    def __init__(self): self.lm={}; self.traj=[]; self.loops=0; self.qual=0.0
    def update(self, lat, lng, hdg):
        self.traj.append([lat,lng])
        if len(self.traj)>300: self.traj.pop(0)
        for name,(nlat,nlng) in NODES.items():
            if math.hypot(lat-nlat,lng-nlng)<0.012:
                if name not in self.lm: self.lm[name]={"conf":0.15,"obs":1}
                else: self.lm[name]["conf"]=min(1.0,self.lm[name]["conf"]+0.012); self.lm[name]["obs"]+=1
        if len(self.traj)>60 and math.hypot(lat-self.traj[0][0],lng-self.traj[0][1])<0.0008:
            self.loops+=1
        self.qual=min(100.0,len(self.lm)/max(len(NODES),1)*100)
        return {"landmarks":len(self.lm),"quality":round(self.qual,1),"loops":self.loops,
                "traj_pts":len(self.traj),"algo":"EKF-SLAM"}

class YOLOAlgo:
    CLS=["Person","Vehicle","Fire","Smoke","Animal","Debris","Drone"]
    COL={"Fire":"#ef4444","Smoke":"#f97316","Person":"#22c55e","Vehicle":"#3b82f6","Drone":"#a855f7"}
    def __init__(self): self.frame=0; self.total=0; self.fire=False
    def detect(self, emg):
        self.frame+=1; n=random.randint(1,5) if emg else random.randint(0,3)
        dets=[{"cls":random.choice(self.CLS),"conf":round(random.uniform(0.6,0.99),2),
               "bbox":[random.randint(10,300),random.randint(10,180),random.randint(30,100),random.randint(30,80)]} for _ in range(n)]
        if emg and random.random()>.4: dets.append({"cls":"Fire","conf":0.94,"bbox":[80,60,260,180],"col":"#ef4444"})
        self.total+=len(dets); self.fire=any(d["cls"]=="Fire" for d in dets)
        return {"dets":dets,"count":len(dets),"frame":self.frame,"fps":30,"fire":self.fire,"total":self.total,"algo":"YOLO v8+OpenCV"}

class QLearningAlgo:
    ACT=["patrol","emergency_response","return_home","hover","investigate","deploy_suppression"]
    def __init__(self): self.Q={}; self.eps=0.15; self.a=0.14; self.g=0.95; self.ep=0; self.rwd=0.0; self.last="patrol"
    def act(self, bat, emg, obs):
        s=(int(bat/25),int(emg),int(obs))
        if s not in self.Q: self.Q[s]={a:random.uniform(-0.1,0.1) for a in self.ACT}
        action=random.choice(self.ACT) if random.random()<self.eps else max(self.Q[s],key=self.Q[s].get)
        r=1.5 if emg and action=="emergency_response" else -0.03
        ns=(int(max(0,bat-0.1)/25),int(emg),int(obs))
        if ns not in self.Q: self.Q[ns]={a:0.0 for a in self.ACT}
        self.Q[s][action]+=self.a*(r+self.g*max(self.Q[ns].values())-self.Q[s][action])
        self.rwd+=r; self.ep+=1; self.eps=max(0.04,self.eps*0.9999); self.last=action
        return {"action":action,"q":round(self.Q[s][action],5),"eps":round(self.eps,4),
                "states":len(self.Q),"ep":self.ep,"reward":round(self.rwd,2),"algo":"Q-Learning RL"}

class VFHAlgo:
    SAFE=0.0025; OBS=[(11.0165,76.9562),(11.0175,76.9548),(11.0160,76.9575)]
    def __init__(self): self.near=False; self.evasions=0
    def compute(self, lat, lng):
        nearest=min(math.hypot(lat-o[0],lng-o[1]) for o in self.OBS)
        self.near=nearest<self.SAFE
        if self.near: self.evasions+=1
        return {"near":self.near,"nearest_m":round(nearest*111000,1),"evasions":self.evasions,"algo":"VFH Obstacle Avoidance"}

class MPCAlgo:
    def __init__(self,N=10): self.N=N; self.cost=4.82; self.calls=0
    def optimize(self, alt, spd):
        self.calls+=1; ae=185-alt; ve=spd-20
        c=sum((ae**2+0.1*ve**2)*(0.95**t) for t in range(self.N))
        self.cost=round(c,3)
        return {"N":self.N,"cost":self.cost,"ae":round(ae,3),"ve":round(ve,3),"calls":self.calls,"algo":"MPC predictive control"}

class PhysicsAlgo:
    def __init__(self):
        h=NODES["hangar"]; self.lat=h[0]; self.lng=h[1]
        self.vl=0.0; self.vg=0.0; self.alt=150.0; self.hdg=0.0; self.n=0
    def step(self, ul, ug, dt=0.5):
        self.n+=1; self.vl=(self.vl+ul*600)*0.85; self.vg=(self.vg+ug*600)*0.85
        vm=math.hypot(self.vl,self.vg)
        if vm>0.0003: self.vl*=0.0003/vm; self.vg*=0.0003/vm
        self.lat+=self.vl*dt; self.lng+=self.vg*dt
        self.alt=max(80,min(400,self.alt+random.gauss(0,0.3)))
        if vm>1e-9: self.hdg=math.degrees(math.atan2(self.vg,self.vl))%360
        return {"lat":round(self.lat,7),"lng":round(self.lng,7),"alt_ft":round(self.alt,1),
                "spd_mph":round(vm*111000*2.237,2),"hdg":round(self.hdg,1),"step":self.n,"algo":"Gazebo F=ma"}

class CircularAlgo:
    def __init__(self,cx,cy,rl=0.003,rg=0.004,w=0.01): self.cx=cx;self.cy=cy;self.rl=rl;self.rg=rg;self.w=w;self.th=0.0
    def step(self,dt): self.th=(self.th+self.w*dt)%(2*math.pi); return (self.cx+self.rl*math.cos(self.th),self.cy+self.rg*math.sin(self.th))

class PubSubAlgo:
    def __init__(self): self._c={}
    def pub(self,t): self._c[t]=self._c.get(t,0)+1
    def stats(self): return {"counts":self._c,"total":sum(self._c.values()),"algo":"ROS2 Pub/Sub"}

# ═══════════════════════════════════════════════════════════════════════════
# DRONE SYSTEM
# ═══════════════════════════════════════════════════════════════════════════
class DroneSystem:
    ALERT_IV = ALERT_INTERVAL
    def __init__(self):
        self.bat=BatteryAlgo(); self.pid=PIDAlgo(); self.kal=KalmanAlgo()
        self.ast=AStarAlgo(); self.dij=DijkstraAlgo(); self.slam=SLAMAlgo()
        self.yolo=YOLOAlgo(); self.rl=QLearningAlgo(); self.vfh=VFHAlgo()
        self.mpc=MPCAlgo(); self.phy=PhysicsAlgo(); self.circ=CircularAlgo(11.0168,76.9558)
        self.ps=PubSubAlgo()
        self.emergency=True; self.flying=True; self.mode="patrol"
        self.target=[NODES["csbs"][0],NODES["csbs"][1]]
        self.tick=0; self.t0=time.time(); self.last_alert=time.time()
        self.pending_alerts=[]; self.total_dist=0.0; self.prev_pos=[NODES["hangar"][0],NODES["hangar"][1]]
        self.ast_r=self.ast.find(); self.dij_r=self.dij.find()
        self._sched_idx=0

    def _sched_popup(self):
        msgs=[
            ("warning","🎯 PID Status",f"LAT error={self.pid.prev:.6f} output={self.pid.compute(self.phy.alt)['output']:.6f} | calls stable","PID Controller"),
            ("info","🗺️ SLAM Map Update",f"Quality={self.slam.qual:.0f}% | {len(self.slam.lm)} landmarks | loops={self.slam.loops}","EKF-SLAM"),
            ("info","🤖 Q-Learning Update",f"Action={self.rl.last.upper()} | ε={self.rl.eps:.4f} | states={len(self.rl.Q)} | reward={self.rl.rwd:.2f}","Q-Learning RL"),
            ("info","📐 MPC Report",f"N={self.mpc.N}-step | cost={self.mpc.cost:.4f} | solves={self.mpc.calls}","MPC Predictive Control"),
            ("info","📡 Kalman Fusion",f"x̂={self.kal.x:.3f} | P={self.kal.P:.5f} | K={self.kal.K:.4f} | updates={self.kal.n}","Kalman Filter"),
            ("info","🔍 A* + Dijkstra",f"A*:{' → '.join(self.ast_r.get('path',[]))} ({self.ast_r.get('dist_m',0)}m) | Dijkstra:{self.dij_r.get('dist_m',0)}m","A* + Dijkstra"),
            ("warning" if self.yolo.fire else "info","👁️ YOLO Report",f"Frame#{self.yolo.frame} | fire={'🔥ACTIVE' if self.yolo.fire else '✅CLEAR'} | total={self.yolo.total}","YOLO v8 + OpenCV"),
            ("info","⚙️ Gazebo Physics",f"alt={self.phy.alt:.1f}ft | hdg={self.phy.hdg:.1f}° | step={self.phy.n} | mass=5.5kg","Gazebo Physics"),
            ("info","🔋 Battery Monitor",f"level={self.bat.v:.1f}% | ETA={self.bat.v*.5:.0f}min | temp={self.bat.temp:.1f}°C","Linear Decrement"),
        ]
        a=msgs[self._sched_idx%len(msgs)]; self._sched_idx+=1
        return {"type":a[0],"title":a[1],"msg":a[2],"algo":a[3],"ts":datetime.now().isoformat()}

    def update(self, dt=0.5):
        self.tick+=1; now=time.time()
        b=self.bat.update(dt,self.emergency); self.ps.pub("/battery")
        tlat,tlng=self.target
        vfh=self.vfh.compute(self.phy.lat,self.phy.lng)
        mpc=self.mpc.optimize(self.phy.alt,self.phy.spd_mph if hasattr(self.phy,"spd_mph") else 22)
        pid_r=self.pid.compute(self.phy.alt); self.ps.pub("/pid")
        ul,ug=mpc["ae"]*1e-5,(tlng-self.phy.lng)*0.0002
        ph=self.phy.step(ul,ug,dt)
        self.kal.update(ph["alt"]); sl=self.slam.update(ph["lat"],ph["lng"],ph["hdg"]); self.ps.pub("/slam")
        yo=self.yolo.detect(self.emergency)
        rl=self.rl.act(b["level"],self.emergency,vfh["near"]); self.ps.pub("/rl")
        circ=self.circ.step(dt)
        d=math.hypot(ph["lat"]-self.prev_pos[0],ph["lng"]-self.prev_pos[1])*111000
        self.total_dist+=d; self.prev_pos=[ph["lat"],ph["lng"]]
        alerts=list(self.pending_alerts); self.pending_alerts=[]
        if now-self.last_alert>=self.ALERT_IV: self.last_alert=now; alerts.append(self._sched_popup())
        if b["level"]<20 and self.tick%120==0:
            alerts.append({"type":"emergency","title":"🔋 CRITICAL BATTERY",
                           "msg":f"Battery {b['level']:.1f}%! Return to base immediately.","algo":"Linear Decrement","ts":datetime.now().isoformat()})
        return {"type":"state","tick":self.tick,"uptime":round(now-self.t0,1),
                "drone":{"lat":ph["lat"],"lng":ph["lng"],"alt_ft":ph["alt_ft"],"spd_mph":ph["spd_mph"],
                         "hdg":ph["hdg"],"mode":self.mode,"emergency":self.emergency,"flying":self.flying,"total_dist_m":round(self.total_dist,1)},
                "battery":b,"kalman":self.kal.update(ph["alt"]+random.gauss(0,0.5)),
                "slam":sl,"yolo":yo,"pid":pid_r,"mpc":mpc,"vfh":vfh,"rl":rl,"physics":ph,
                "paths":{"astar":self.ast_r,"dijkstra":self.dij_r,"nodes":{k:list(v) for k,v in NODES.items()}},
                "pubsub":self.ps.stats(),"circular":[round(circ[0],7),round(circ[1],7)],
                "alerts":alerts}

    def command(self, cmd):
        a=cmd.get("action","")
        if a=="set_emergency": self.emergency=bool(cmd.get("value",True)); return {"ok":True}
        if a=="return_home":   self.target=list(NODES["hangar"]); self.mode="return_home"; return {"ok":True}
        if a=="set_target":
            n=cmd.get("node","ground")
            if n in NODES: self.target=list(NODES[n]); self.mode=f"go_{n}"; self.ast_r=self.ast.find(n,"csbs"); return {"ok":True}
        if a=="replan": self.ast_r=self.ast.find(); self.dij_r=self.dij.find(); return {"ok":True}
        if a=="trigger_alert": self.pending_alerts.append(self._sched_popup()); return {"ok":True}
        return {"ok":False,"error":"unknown"}

# ═══════════════════════════════════════════════════════════════════════════
# WEBSOCKET MANAGER
# ═══════════════════════════════════════════════════════════════════════════
class WSManager:
    def __init__(self): self.conns: List[Dict] = []  # {ws, user_id, role}
    async def connect(self, ws: WebSocket, user_id: int, role: str):
        await ws.accept(); self.conns.append({"ws":ws,"user_id":user_id,"role":role})
    def drop(self, ws: WebSocket):
        self.conns=[c for c in self.conns if c["ws"]!=ws]
    async def broadcast(self, data: dict, role: str = None):
        msg=json.dumps(data,default=str); dead=[]
        for c in self.conns:
            if role and c["role"]!=role: continue
            try: await c["ws"].send_text(msg)
            except: dead.append(c)
        for c in dead: self.conns.remove(c)
    async def push_notification(self, notif: dict):
        """Push notification to admins."""
        await self.broadcast({"type":"notification","data":notif}, role="admin")

# ═══════════════════════════════════════════════════════════════════════════
# FASTAPI APP
# ═══════════════════════════════════════════════════════════════════════════
app = FastAPI(title="Master Drone AI v4.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
drone   = DroneSystem()
wsmgr   = WSManager()

# ── Pydantic models ────────────────────────────────────────────────────────
class LoginReq(BaseModel):
    username: str; password: str

class RegisterReq(BaseModel):
    username: str; password: str; email: str
    full_name: str = ""; phone: str = ""; department: str = ""
    role: str = "user"

class ComplaintReq(BaseModel):
    title: str; description: str
    type: str = "other"; location: str = ""
    latitude: float = None; longitude: float = None
    priority: str = "medium"

class UpdateComplaintReq(BaseModel):
    status: str = None; priority: str = None
    drone_dispatched: bool = None; drone_id: str = None
    admin_notes: str = None

class ChatReq(BaseModel):
    message: str; session_id: str = ""

class DroneCmd(BaseModel):
    action: str; value: Any = None; node: str = None; mode: str = None

# ── AUTH ENDPOINTS ─────────────────────────────────────────────────────────
@app.post("/api/auth/login")
async def login(req: LoginReq, request: Request):
    user = (DB.q("SELECT * FROM users WHERE username=%s AND is_active=1",(req.username,))
            if DB._conn else DB.mem_find("users",username=req.username,is_active=True))
    if not user or not check_pw(req.password, user["password_hash"]):
        raise HTTPException(status_code=401, detail="Invalid credentials")
    token = create_session(user["id"])
    if DB._conn: DB.q("UPDATE users SET last_login=%s WHERE id=%s",(datetime.now().isoformat(),user["id"]))
    # audit
    DB.q("INSERT INTO audit_log(user_id,action,ip_address) VALUES(%s,'login',%s)",(user["id"],request.client.host)) if DB._conn else None
    return {"token":token,"role":user["role"],"username":user["username"],
            "full_name":user.get("full_name",""),"avatar":user.get("avatar","👤")}

@app.post("/api/auth/register")
async def register(req: RegisterReq):
    exists = (DB.q("SELECT id FROM users WHERE username=%s OR email=%s",(req.username,req.email))
              if DB._conn else (DB.mem_find("users",username=req.username) or DB.mem_find("users",email=req.email)))
    if exists: raise HTTPException(status_code=400, detail="Username or email already exists")
    avatars={"admin":"🛡️","user":"👤"}; av=avatars.get(req.role,"👤")
    row={"username":req.username,"password_hash":hash_pw(req.password),"email":req.email,
         "full_name":req.full_name,"phone":req.phone,"department":req.department,
         "role":req.role if req.role in ("admin","user") else "user","avatar":av,"is_active":True}
    if DB._conn:
        DB.q("INSERT INTO users(username,password_hash,email,full_name,phone,department,role,avatar) "
             "VALUES(%s,%s,%s,%s,%s,%s,%s,%s)",
             tuple(row[k] for k in ["username","password_hash","email","full_name","phone","department","role","avatar"]))
    else: DB.mem_insert("users",row)
    return {"ok":True,"msg":"Account created. Please login."}

@app.post("/api/auth/logout")
async def logout(user=Depends(require_auth)):
    if DB._conn: DB.q("DELETE FROM sessions WHERE user_id=%s",(user["id"],))
    else: _mem["sessions"]=[s for s in _mem["sessions"] if s.get("user_id")!=user["id"]]
    return {"ok":True}

@app.get("/api/auth/me")
async def me(user=Depends(require_auth)):
    u={k:user[k] for k in ["id","username","email","full_name","phone","department","role","avatar"] if k in user}
    return u

# ── COMPLAINT ENDPOINTS ────────────────────────────────────────────────────
@app.post("/api/complaints")
async def create_complaint(req: ComplaintReq, user=Depends(require_auth)):
    row={"user_id":user["id"],"title":req.title,"description":req.description,
         "type":req.type,"location":req.location,"latitude":req.latitude,
         "longitude":req.longitude,"priority":req.priority,"status":"pending",
         "drone_dispatched":False,"drone_id":None,"admin_notes":None}
    if DB._conn:
        cid=DB.q("INSERT INTO complaints(user_id,title,description,type,location,latitude,longitude,priority) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)",
                 (user["id"],req.title,req.description,req.type,req.location,req.latitude,req.longitude,req.priority))
        row["id"]=cid
    else: cid=DB.mem_insert("complaints",row)
    # Create notification for admins
    notif={"type":"new_complaint","title":f"🆘 New Emergency Report",
           "message":f"{user.get('full_name',user['username'])} filed: {req.title} [{req.type.upper()}] — Priority: {req.priority.upper()}",
           "complaint_id":cid,"is_read":False,"target_role":"admin","created_at":datetime.now().isoformat()}
    if DB._conn: DB.q("INSERT INTO notifications(target_role,type,title,message,complaint_id) VALUES('admin',%s,%s,%s,%s)",
                      ("new_complaint",notif["title"],notif["message"],cid))
    else: DB.mem_insert("notifications",notif)
    await wsmgr.push_notification(notif)
    return {"ok":True,"complaint_id":cid,"msg":"Emergency report submitted. Authorities notified."}

@app.get("/api/complaints")
async def list_complaints(user=Depends(require_auth)):
    if user["role"]=="admin":
        rows=(DB.q("SELECT c.*,u.username,u.full_name,u.avatar FROM complaints c JOIN users u ON c.user_id=u.id ORDER BY c.created_at DESC LIMIT 100",many=True)
              if DB._conn else _mem["complaints"][::-1])
    else:
        rows=(DB.q("SELECT * FROM complaints WHERE user_id=%s ORDER BY created_at DESC",(user["id"],),many=True)
              if DB._conn else DB.mem_filter("complaints",user_id=user["id"]))
    return {"complaints":rows or []}

@app.get("/api/complaints/{cid}")
async def get_complaint(cid: int, user=Depends(require_auth)):
    row=(DB.q("SELECT c.*,u.username,u.full_name,u.phone FROM complaints c JOIN users u ON c.user_id=u.id WHERE c.id=%s",(cid,))
         if DB._conn else DB.mem_find("complaints",id=cid))
    if not row: raise HTTPException(404,"Not found")
    if user["role"]!="admin" and row.get("user_id")!=user["id"]: raise HTTPException(403,"Forbidden")
    return row

@app.patch("/api/complaints/{cid}")
async def update_complaint(cid: int, req: UpdateComplaintReq, user=Depends(require_admin)):
    updates={}
    if req.status:           updates["status"]=req.status
    if req.priority:         updates["priority"]=req.priority
    if req.admin_notes:      updates["admin_notes"]=req.admin_notes
    if req.drone_dispatched is not None: updates["drone_dispatched"]=req.drone_dispatched
    if req.drone_id:         updates["drone_id"]=req.drone_id
    if not updates: return {"ok":True}
    if DB._conn:
        sets=",".join(f"{k}=%s" for k in updates)
        DB.q(f"UPDATE complaints SET {sets},updated_at=NOW() WHERE id=%s",(*updates.values(),cid))
    else: DB.mem_update("complaints",cid,**updates)
    # Notify user
    comp=(DB.q("SELECT * FROM complaints WHERE id=%s",(cid,)) if DB._conn else DB.mem_find("complaints",id=cid))
    if comp:
        status_emoji={"pending":"⏳","acknowledged":"👁️","in_progress":"🚀","resolved":"✅","closed":"🔒"}.get(req.status or "","📋")
        notif={"type":"status_update","title":f"{status_emoji} Your Report Updated",
               "message":f"Your complaint '{comp.get('title','')}' is now {(req.status or 'updated').upper()}. Admin notes: {req.admin_notes or 'None'}",
               "target_user_id":comp.get("user_id"),"target_role":"user","is_read":False,"complaint_id":cid,"created_at":datetime.now().isoformat()}
        if DB._conn: DB.q("INSERT INTO notifications(target_role,target_user_id,type,title,message,complaint_id) VALUES('user',%s,%s,%s,%s,%s)",
                          (comp.get("user_id"),"status_update",notif["title"],notif["message"],cid))
        else: DB.mem_insert("notifications",notif)
        await wsmgr.broadcast({"type":"notification","data":notif})
    return {"ok":True}

# ── NOTIFICATION ENDPOINTS ─────────────────────────────────────────────────
@app.get("/api/notifications")
async def get_notifications(user=Depends(require_auth)):
    if user["role"]=="admin":
        rows=(DB.q("SELECT * FROM notifications WHERE target_role IN ('admin','all') ORDER BY created_at DESC LIMIT 50",many=True)
              if DB._conn else [n for n in _mem["notifications"] if n.get("target_role") in ("admin","all")])
    else:
        rows=(DB.q("SELECT * FROM notifications WHERE (target_role='user' AND target_user_id=%s) OR target_role='all' ORDER BY created_at DESC LIMIT 30",(user["id"],),many=True)
              if DB._conn else [n for n in _mem["notifications"] if n.get("target_role")=="all" or n.get("target_user_id")==user["id"]])
    return {"notifications":rows or []}

@app.get("/api/notifications/unread-count")
async def unread_count(user=Depends(require_auth)):
    if user["role"]=="admin":
        c=(DB.q("SELECT COUNT(*) as c FROM notifications WHERE target_role IN ('admin','all') AND is_read=0") or {"c":0})
    else:
        c=(DB.q("SELECT COUNT(*) as c FROM notifications WHERE ((target_role='user' AND target_user_id=%s) OR target_role='all') AND is_read=0",(user["id"],)) or {"c":0})
    if not DB._conn:
        c={"c": sum(1 for n in _mem["notifications"] if not n.get("is_read") and (n.get("target_role")=="all" or (user["role"]=="admin" and n.get("target_role")=="admin") or n.get("target_user_id")==user["id"]))}
    return {"count":c.get("c",0) if isinstance(c,dict) else 0}

@app.post("/api/notifications/mark-read")
async def mark_read(user=Depends(require_auth)):
    if DB._conn: DB.q("UPDATE notifications SET is_read=1 WHERE target_role=%s",(user["role"],))
    else:
        for n in _mem["notifications"]:
            if n.get("target_role")==user["role"] or n.get("target_user_id")==user["id"]: n["is_read"]=True
    return {"ok":True}

# ── ADMIN ENDPOINTS ────────────────────────────────────────────────────────
@app.get("/api/admin/stats")
async def admin_stats(user=Depends(require_admin)):
    if DB._conn:
        tc=DB.q("SELECT COUNT(*) as c FROM complaints") or {"c":0}
        pc=DB.q("SELECT COUNT(*) as c FROM complaints WHERE status='pending'") or {"c":0}
        uc=DB.q("SELECT COUNT(*) as c FROM users WHERE role='user'") or {"c":0}
        ec=DB.q("SELECT COUNT(*) as c FROM complaints WHERE type='fire' AND status='in_progress'") or {"c":0}
        bytype=DB.q("SELECT type,COUNT(*) as cnt FROM complaints GROUP BY type",many=True) or []
        bystatus=DB.q("SELECT status,COUNT(*) as cnt FROM complaints GROUP BY status",many=True) or []
    else:
        tc={"c":len(_mem["complaints"])}
        pc={"c":sum(1 for c in _mem["complaints"] if c.get("status")=="pending")}
        uc={"c":sum(1 for u in _mem["users"] if u.get("role")=="user")}
        ec={"c":sum(1 for c in _mem["complaints"] if c.get("type")=="fire")}
        bytype=[]; bystatus=[]
    return {"total_complaints":tc.get("c",0),"pending":pc.get("c",0),
            "total_users":uc.get("c",0),"active_emergencies":ec.get("c",0),
            "by_type":bytype,"by_status":bystatus}

@app.get("/api/admin/users")
async def admin_users(user=Depends(require_admin)):
    rows=(DB.q("SELECT id,username,email,full_name,role,department,avatar,is_active,created_at,last_login FROM users ORDER BY created_at DESC",many=True)
          if DB._conn else [{k:u.get(k) for k in ["id","username","email","full_name","role","department","avatar","is_active","created_at"]} for u in _mem["users"]])
    return {"users":rows or []}

# ── CHATBOT ENDPOINT ───────────────────────────────────────────────────────
DRONE_SYSTEM_PROMPT = """You are DroneAI Assistant — the intelligent support system for Master Drone Advanced Surveillance v4.0 deployed on a Tamil Nadu university campus.

You help:
1. Emergency responders with disaster management guidance
2. Campus users filing emergency complaints
3. Admins analyzing drone surveillance data
4. Anyone needing guidance on fire/flood/disaster protocols

Campus Drone Fleet: DHMR-3200 to DHMR-3207 (8 active drones)
Campus: Coimbatore, Tamil Nadu | Blocks: CSBS, AI&DS, EEE, AI&ML, Admin, Auditorium

Active Algorithms: PID, Kalman Filter, A*, Dijkstra, SLAM, YOLO v8, Q-Learning, VFH, MPC, Gazebo Physics, Linear Decrement Battery

Current Emergency: CSBS Block — Fire detected (135°F thermal, smoke confirmed)

Be concise, technical when needed, and always prioritize safety. Give actionable guidance."""

@app.post("/api/chat")
async def chat(req: ChatReq, user=Depends(require_auth)):
    # Get recent history
    hist=[]
    if DB._conn:
        rows=DB.q("SELECT role,message FROM chat_history WHERE user_id=%s AND session_id=%s ORDER BY created_at DESC LIMIT 10",(user["id"],req.session_id),many=True) or []
        hist=[{"role":r["role"],"content":r["message"]} for r in reversed(rows)]
    else:
        rows=[h for h in _mem["chat_history"] if h.get("user_id")==user["id"] and h.get("session_id")==req.session_id][-10:]
        hist=[{"role":r["role"],"content":r["message"]} for r in rows]
    hist.append({"role":"user","content":req.message})

    # Call Claude API
    reply=""
    if CLAUDE_KEY and HTTPX_OK:
        try:
            async with httpx.AsyncClient(timeout=30) as client:
                resp=await client.post("https://api.anthropic.com/v1/messages",
                    headers={"x-api-key":CLAUDE_KEY,"anthropic-version":"2023-06-01","content-type":"application/json"},
                    json={"model":"claude-sonnet-4-20250514","max_tokens":500,
                          "system":DRONE_SYSTEM_PROMPT,"messages":hist})
                data=resp.json()
                reply=data.get("content",[{}])[0].get("text","")
        except Exception as e: reply=""
    if not reply:
        reply=_rule_based_chat(req.message)

    # Save history
    for role,msg in [("user",req.message),("assistant",reply)]:
        row={"user_id":user["id"],"session_id":req.session_id,"role":role,"message":msg}
        if DB._conn: DB.q("INSERT INTO chat_history(user_id,session_id,role,message) VALUES(%s,%s,%s,%s)",(user["id"],req.session_id,role,msg))
        else: DB.mem_insert("chat_history",row)
    return {"reply":reply,"session_id":req.session_id}

def _rule_based_chat(msg: str) -> str:
    m=msg.lower()
    if any(w in m for w in ["fire","smoke","burn","flame"]): return "🔥 Fire Protocol: 1) Call Fire Station: 101  2) Evacuate via nearest exit  3) Do NOT use elevators  4) Meet at assembly point  5) Drone DHMR-3200 has been dispatched with YOLO thermal detection. ETA: 2 min."
    if any(w in m for w in ["flood","water","rain","inundat"]): return "🌊 Flood Protocol: 1) Move to elevated floors  2) Do not wade through water  3) Call emergency: 108  4) Drones deployed for aerial survey  5) A* algorithm calculating evacuation routes."
    if any(w in m for w in ["battery","power","charge"]): return "🔋 Current drone battery: 87%. Linear Decrement algorithm monitors drain. At 20% → automatic RTH triggered. ETA to base: 42 min at current rate."
    if any(w in m for w in ["algorithm","pid","kalman","slam","yolo","mpc","a*","dijkstra"]): return "⚡ Active Algorithms: PID (flight stability), Kalman Filter (sensor fusion), A* (path planning), Dijkstra (optimal routing), SLAM (mapping), YOLO v8 (object detection), Q-Learning (autonomous decisions), VFH (obstacle avoidance), MPC (trajectory), Gazebo Physics, Linear Decrement (battery). All systems nominal."
    if any(w in m for w in ["complaint","report","emergency","help","sos"]): return "🆘 To file an emergency report: Go to Report Emergency tab → Fill in the form → Submit. Admin will be notified instantly and a drone can be dispatched. For immediate help call: Fire 101 | Medical 108 | Police 100."
    if any(w in m for w in ["drone","dhmr","deploy","dispatch"]): return "🚁 Drone Fleet: DHMR-3200 (CSBS Emergency), DHMR-3201 (EEE Thermal), DHMR-3202 (Ground Level), DHMR-3205/06 (Chennai Flood). Use admin panel to dispatch drones to specific coordinates."
    if any(w in m for w in ["csbs","block","campus"]): return "🏢 CSBS Block Status: HIGH RISK 🔴 | Thermal: 135°F | Smoke: DETECTED | Drone: DHMR-3200 on scene | A* optimal path computed | SLAM mapping active."
    if any(w in m for w in ["hello","hi","hey","helo"]): return "👋 Hello! I'm DroneAI Assistant. I can help with:\n• Emergency protocols\n• Drone status & algorithms\n• Filing complaints\n• Disaster management\n• Campus block status\nWhat do you need help with?"
    return "🤖 I understand. I'm the Master Drone AI Assistant. I can help with emergency protocols, drone status, algorithm explanations, complaint filing, and disaster management. Could you be more specific about what you need? Type 'help' for a list of commands."

# ── DRONE WEBSOCKET ────────────────────────────────────────────────────────
@app.websocket("/ws")
async def ws_ep(ws: WebSocket, token: str = ""):
    user=get_user_by_token(token) if token else None
    role=user.get("role","user") if user else "user"
    uid=user.get("id",0) if user else 0
    await wsmgr.connect(ws, uid, role)
    try:
        while True:
            try:
                raw=await asyncio.wait_for(ws.receive_text(), timeout=0.05)
                result=drone.command(json.loads(raw))
                await ws.send_text(json.dumps({"type":"cmd_result","data":result}))
            except asyncio.TimeoutError: pass
    except WebSocketDisconnect: wsmgr.drop(ws)

@app.get("/api/drone/state")
async def drone_state(user=Depends(require_auth)):
    return drone.update(0)

@app.post("/api/drone/command")
async def drone_cmd(req: DroneCmd, user=Depends(require_admin)):
    return drone.command(req.dict())

async def control_loop():
    while True:
        await asyncio.sleep(0.5)
        try:
            state=drone.update(0.5)
            await wsmgr.broadcast(state)
        except Exception as e: print(f"[LOOP] {e}")

@app.on_event("startup")
async def startup():
    DB.connect(); seed_defaults()
    asyncio.create_task(control_loop())
    print(f"\n✅ Master Drone AI Backend v4.0 running → http://0.0.0.0:8000")
    print(f"   WS: ws://localhost:8000/ws?token=<jwt>")
    print(f"   MySQL: {'Connected' if DB._conn else 'In-Memory'}")
    print(f"   Default admin: admin / admin123")
    print(f"   Default user:  user  / user123\n")

@app.get("/health")
async def health(): return {"ok":True,"tick":drone.tick,"mysql":bool(DB._conn),"ws_clients":len(wsmgr.conns)}

if __name__=="__main__":
    uvicorn.run(app,host="0.0.0.0",port=8000,log_level="warning")
