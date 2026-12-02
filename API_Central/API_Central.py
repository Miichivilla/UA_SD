"""API_Central - API REST de WaterManagement (la consumen el Front y WM_W).

Es un servicio INDEPENDIENTE de WM_Central: se comunica con ella solo a través de Kafka
  - lee la foto del estado que WM_Central publica cada segundo en  wm.central.state
  - reenvía las órdenes del Front y las alertas de WM_W por      wm.central.ctl
Así, si API_Central (o el Front) se cae, el servicio de riego sigue funcionando.

GET    /api/status                    estado de los servicios (Central, Kafka, Registry, WM_W, OpenWeather)
GET    /api/state                     todo junto (lo usa el Front: una sola petición por refresco)
GET    /api/ws        /api/ws/{id}    estaciones de riego
GET    /api/operators                 operarios de campo (FO)
GET    /api/waterings                 riegos en curso y últimos terminados
GET    /api/weather   /api/alerts     clima por WS y alertas activas
GET    /api/events    /api/audit      eventos en tiempo real y registro de auditoría
POST   /api/ws/{id|ALL}/watering      {"duration": 30}         iniciar riego
PUT    /api/ws/{id|ALL}               {"blocked": true|false}  bloquear / activar
DELETE /api/ws/{id}/key                                        restaurar (revocar) las claves de la WS
PUT    /api/weather/{id}              {"city","temp","desc","alert","reason"}   (WM_W)
DELETE /api/weather/{id}                                       la WS deja de tener localización (WM_W)
PUT    /api/weather                   {"ok": bool, "msg": "..."}  estado de la conexión WM_W-OpenWeather
"""
import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from wm_common import T_CTL, T_STATE, color, connect_kafka, env, log, poll_json

CENTRAL_TIMEOUT = 4      # s sin foto de estado -> WM_Central caída


def say(msg, col=None):
    log("API_CENTRAL", msg, col)


class Api:
    def __init__(self, args):
        self.args = args
        self.bus = None
        self.kafka_ok = False
        self.state = {}               # última foto publicada por WM_Central
        self.state_ts = 0.0
        self.lock = threading.Lock()
        self.central_was_up = None

    # ------------------------------------------------------------------ Kafka
    def kafka_loop(self):
        while True:
            self.bus = connect_kafka(self.args.kafka, "wm-api-central", say)
            self.kafka_ok = True
            try:
                c = self.bus.tail_consumer([T_STATE])
                while True:
                    m, _ = poll_json(c, 1.0)
                    if m and m.get("t") == "STATE":
                        with self.lock:
                            self.state, self.state_ts = m, time.time()
                    self.check_central()
            except Exception as e:
                say(f"Conexión con Kafka perdida: {e}. Reintentando...", "red")
                self.kafka_ok = False
                time.sleep(3)

    def central_up(self):
        return time.time() - self.state_ts < CENTRAL_TIMEOUT

    def check_central(self):
        up = self.central_up()
        if up != self.central_was_up:
            if up:
                say("Recibiendo el estado de WM_Central", "green")
            elif self.central_was_up is not None:
                say("WM_Central no disponible (no publica su estado)", "red")
            self.central_was_up = up

    def ctl(self, msg):
        """Envía una orden a WM_Central por Kafka. Devuelve (código HTTP, respuesta)."""
        if not self.central_up():
            return 503, {"error": "WM_Central no disponible"}
        if not (self.bus and self.bus.send_sync(T_CTL, msg)):
            return 503, {"error": "Kafka no disponible"}
        return 202, {"ok": True, "sent": msg}

    # ------------------------------------------------------------------ vistas
    def status(self):
        s = self.state
        up = self.central_up()
        return {"central": up, "kafka": self.kafka_ok, "updated": self.state_ts or None,
                "registry": s.get("registry", {}).get("up") if up else None,
                "registry_msg": s.get("registry", {}).get("msg", "") if up else "",
                "wm_w": s.get("wm_w", {}).get("up") if up else None,
                "openweather": s.get("openweather", {}).get("ok") if up else None,
                "openweather_msg": s.get("openweather", {}).get("msg", "") if up else ""}

    def full(self):
        with self.lock:
            s = dict(self.state)
        s.pop("t", None)
        s["status"] = self.status()
        return s

    def get(self, key, default=None):
        with self.lock:
            return self.state.get(key, default if default is not None else [])

    # ------------------------------------------------------------------ servidor HTTP
    def serve(self):
        api = self

        class Handler(BaseHTTPRequestHandler):
            server_version = "API_Central/2.0"

            def log_message(self, *a):
                pass

            def client_ip(self):
                return (self.headers.get("X-Forwarded-For") or self.client_address[0]).split(",")[0].strip()

            def reply(self, code, data):
                body = json.dumps(data, ensure_ascii=False).encode()
                self.send_response(code)
                self.cors()
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)
                if self.command != "GET":
                    say(f"{self.client_ip()} {self.command} {self.path} -> {code}",
                        "green" if code < 300 else "yellow")

            def cors(self):
                # El Front se sirve desde otro dominio: hay que permitir las peticiones de otros orígenes
                self.send_header("Access-Control-Allow-Origin", "*")
                self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
                self.send_header("Access-Control-Allow-Headers", "Content-Type")

            def body(self):
                n = int(self.headers.get("Content-Length", 0) or 0)
                try:
                    return json.loads(self.rfile.read(n) or b"{}") if n else {}
                except ValueError:
                    return None

            def parts(self):
                p = [x for x in self.path.split("?")[0].split("/") if x]
                return p[1:] if p[:1] == ["api"] else None

            def do_OPTIONS(self):
                self.send_response(204)
                self.cors()
                self.end_headers()

            def do_GET(self):
                p = self.parts()
                if p is None or p == []:
                    return self.reply(200, {"service": "API_Central", "endpoints": "/api/state, /api/ws, ..."})
                simple = {"state": api.full, "status": api.status,
                          "operators": lambda: api.get("operators"), "waterings": lambda: api.get("waterings"),
                          "weather": lambda: {"service": api.get("openweather", {}), "wm_w": api.get("wm_w", {}),
                                              "ws": api.get("weather")},
                          "alerts": lambda: [w for w in api.get("weather") if w.get("alert")],
                          "events": lambda: api.get("events"), "audit": lambda: api.get("audit")}
                if len(p) == 1 and p[0] in simple:
                    return self.reply(200, simple[p[0]]())
                if p == ["ws"]:
                    return self.reply(200, api.get("ws"))
                if len(p) == 2 and p[0] == "ws":
                    ws = next((w for w in api.get("ws") if w["id"] == p[1]), None)
                    return self.reply(200, ws) if ws else self.reply(404, {"error": "WS no encontrada"})
                self.reply(404, {"error": "recurso no encontrado"})

            def order(self, action, ws, duration=30):
                code, res = api.ctl({"t": "ORDER", "action": action, "ws": ws, "duration": int(duration or 30),
                                     "who": "FRONT", "ip": self.client_ip()})
                self.reply(code, res)

            def do_POST(self):
                p, d = self.parts(), self.body()
                if d is None:
                    return self.reply(400, {"error": "JSON incorrecto"})
                if p and len(p) == 3 and p[0] == "ws" and p[2] == "watering":
                    return self.order("start", p[1], d.get("duration", 30))
                self.reply(404, {"error": "recurso no encontrado"})

            def do_PUT(self):
                p, d = self.parts(), self.body()
                if d is None:
                    return self.reply(400, {"error": "JSON incorrecto"})
                if p and len(p) == 2 and p[0] == "ws" and "blocked" in d:
                    return self.order("block" if d["blocked"] else "activate", p[1])
                if p and len(p) == 2 and p[0] == "weather":
                    alert = d.get("alert")
                    return self.reply(*api.ctl({"t": "WEATHER", "ws": p[1], "city": d.get("city"),
                                                "temp": d.get("temp"), "desc": d.get("desc", ""),
                                                "alert": None if alert is None else bool(alert),
                                                "reason": d.get("reason", ""), "error": d.get("error", ""),
                                                "ip": self.client_ip()}))
                if p == ["weather"]:
                    return self.reply(*api.ctl({"t": "WEATHER_SVC", "ok": bool(d.get("ok")),
                                                "msg": d.get("msg", ""), "ip": self.client_ip()}))
                self.reply(404, {"error": "recurso no encontrado"})

            def do_DELETE(self):
                p = self.parts()
                if p and len(p) == 3 and p[0] == "ws" and p[2] == "key":
                    return self.order("revoke", p[1])
                if p and len(p) == 2 and p[0] == "weather":
                    return self.reply(*api.ctl({"t": "WEATHER_DEL", "ws": p[1], "ip": self.client_ip()}))
                self.reply(404, {"error": "recurso no encontrado"})

        say(f"API REST escuchando en http://0.0.0.0:{self.args.port}/api", "green")
        ThreadingHTTPServer(("0.0.0.0", self.args.port), Handler).serve_forever()


def main():
    ap = argparse.ArgumentParser(description="API_Central - API REST de WaterManagement")
    ap.add_argument("--port", type=int, default=int(env("PORT", 8080)))
    ap.add_argument("--kafka", default=env("KAFKA_BOOTSTRAP", "localhost:9092"))
    args = ap.parse_args()
    print(color("=" * 64, "cyan"))
    print(color("  API_Central · WaterManagement · SD 26/27", "bold"))
    print(color("=" * 64, "cyan"), flush=True)
    api = Api(args)
    threading.Thread(target=api.kafka_loop, daemon=True).start()
    try:
        api.serve()
    except KeyboardInterrupt:
        say("API_Central detenida")


if __name__ == "__main__":
    main()
