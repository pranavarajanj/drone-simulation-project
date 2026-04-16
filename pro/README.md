# ── requirements.txt ──────────────────────────────────────────────
fastapi>=0.109.0
uvicorn[standard]>=0.27.0
mysql-connector-python>=8.3.0
bcrypt>=4.1.2
httpx>=0.26.0
pydantic>=2.5.0


-- ══════════════════════════════════════════════════════
-- setup.sql  — Run this ONCE before starting the server
-- mysql -u root -p < setup.sql
-- ══════════════════════════════════════════════════════
CREATE DATABASE IF NOT EXISTS master_drone
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;
USE master_drone;
-- Tables are auto-created by the backend on startup.
-- Run this file just to create the database.


# ══════════════════════════════════════════════════════════════════
# README — Master Drone AI Control System v4.0
# ══════════════════════════════════════════════════════════════════

## FEATURES
- 🔐 Login / Register (Admin & User roles)
- 🗄️ MySQL database (auto-fallback to in-memory)
- 🤖 AI Chatbot powered by Claude API
- 📋 Emergency complaint system
- 🔔 Real-time admin notifications (WebSocket)
- 📊 Analytics dashboard
- 👥 User management
- 🚁 Live drone monitoring (13 algorithms)
- 🗺️ Real Leaflet.js map (CartoDB Dark)

## QUICK START

### 1. Install Python dependencies
```bash
pip install fastapi uvicorn mysql-connector-python bcrypt httpx pydantic
```

### 2. Setup MySQL (optional — app works without it)
```bash
mysql -u root -p < setup.sql
# Then edit MYSQL_PASS in backend_v4.py or set env var:
export MYSQL_PASS=your_password
```

### 3. (Optional) Set Claude API key for chatbot
```bash
export ANTHROPIC_API_KEY=sk-ant-...
```

### 4. Start backend
```bash
python backend_v4.py
```
Backend runs at: http://localhost:8000

### 5. Open frontend
Open `frontend.html` in your browser directly.

## DEFAULT ACCOUNTS
| Role  | Username | Password  |
|-------|----------|-----------|
| Admin | admin    | admin123  |
| User  | user     | user123   |
| User  | ravi     | ravi123   |

## API ENDPOINTS
| Method | Path                        | Description              |
|--------|-----------------------------|--------------------------|
| POST   | /api/auth/login             | Login                    |
| POST   | /api/auth/register          | Register                 |
| POST   | /api/auth/logout            | Logout                   |
| GET    | /api/auth/me                | Current user             |
| GET    | /api/complaints             | List complaints          |
| POST   | /api/complaints             | Create complaint         |
| GET    | /api/complaints/{id}        | Get complaint            |
| PATCH  | /api/complaints/{id}        | Update (admin only)      |
| GET    | /api/notifications          | List notifications       |
| GET    | /api/notifications/unread-count | Unread count         |
| POST   | /api/notifications/mark-read | Mark all read           |
| POST   | /api/chat                   | Chat with DroneAI        |
| GET    | /api/admin/stats            | Dashboard stats          |
| GET    | /api/admin/users            | User list                |
| GET    | /api/drone/state            | Current drone state      |
| POST   | /api/drone/command          | Send drone command       |
| WS     | /ws?token=...               | Real-time WebSocket      |
| GET    | /health                     | Health check             |

## 13 ALGORITHMS ACTIVE
1. Linear Decrement (Battery drain model)
2. PID Controller (Flight stabilization)  
3. Kalman Filter (GPS+IMU sensor fusion)
4. A* Path Planning (Optimal navigation)
5. Dijkstra's Algorithm (Route finding)
6. EKF-SLAM (Localization & mapping)
7. YOLO v8 (Computer vision / fire detection)
8. Q-Learning RL (Autonomous decisions)
9. VFH Obstacle Avoidance (Collision prevention)
10. MPC Trajectory Control (Predictive control)
11. Gazebo Physics (Flight dynamics simulation)
12. ROS2 Pub/Sub (Algorithm communication)
13. Constant Velocity Circular Motion (Patrol)

## POPUP ALERTS
- Scheduled every 90 seconds (1.5 minutes) covering all 13 algorithms
- Real-time alerts on: battery critical, fire detection, obstacle proximity
- Complaint notifications push instantly to admin via WebSocket
