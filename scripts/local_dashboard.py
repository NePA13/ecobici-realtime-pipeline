"""See the dashboard on your computer without AWS.

Serves dashboard/ at http://localhost:8000 and a fake API with random stations
around Mexico City, so you can work on the front-end quickly.

    python scripts/local_dashboard.py
"""
import json
import random
import time
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

DASHBOARD = Path(__file__).resolve().parent.parent / "dashboard"
random.seed(7)
NOW = int(time.time())
STATIONS = []
for i in range(1, 181):
    capacity = random.choice([15, 20, 25, 30, 39])
    bikes = random.choice([0, 0, 1, 2, 3] + list(range(4, capacity)))
    STATIONS.append({
        "station_id": str(i),
        "name": f"Estación de prueba {i}",
        "lat": 19.38 + random.random() * 0.07,
        "lon": -99.21 + random.random() * 0.08,
        "capacity": capacity,
        "bikes": bikes,
        "docks": capacity - bikes,
        "is_installed": True,
        "is_renting": random.random() > 0.04,
        "updated_at_ms": NOW * 1000,
        **({"empty_since": NOW - random.randint(60, 5400)} if bikes == 0 else {}),
    })


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(DASHBOARD), **kwargs)

    def send_json(self, body):
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/config.js":
            data = b'window.API_URL = "/api";\n'
            self.send_response(200)
            self.send_header("Content-Type", "application/javascript")
            self.end_headers()
            self.wfile.write(data)
        elif self.path == "/api/stations":
            active = [s for s in STATIONS if s["is_renting"]]
            self.send_json({"summary": {
                "stations": len(STATIONS), "active_stations": len(active),
                "bikes_available": sum(s["bikes"] for s in active),
                "docks_available": sum(s["docks"] for s in active),
                "empty_stations": sum(1 for s in active if s["bikes"] == 0),
                "last_update_ms": NOW * 1000,
            }, "stations": STATIONS})
        elif self.path.startswith("/api/stations/") and "/history" in self.path:
            bikes, points, t = 8, [], (NOW - 24 * 3600) * 1000
            while t < NOW * 1000:
                bikes = max(0, min(20, bikes + random.choice([-2, -1, 0, 1, 2])))
                points.append({"ts": t, "bikes": bikes, "docks": 20 - bikes})
                t += random.randint(5, 40) * 60000
            self.send_json({"points": points})
        else:
            super().do_GET()


if __name__ == "__main__":
    print("Dashboard on http://localhost:8000")
    ThreadingHTTPServer(("127.0.0.1", 8000), Handler).serve_forever()
