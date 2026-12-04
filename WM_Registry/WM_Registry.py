"""WM_Registry - Registro de las Watering Stations (API REST sobre HTTPS).
El canal va cifrado con TLS (HTTPS) con un certificado autofirmado que se genera al arrancar.
Los tokens son aleatorios, caducan a los TOKEN_TTL segundos y en la BD solo se guarda su hash SHA-256.
"""
import argparse
import ipaddress
import json
import os
import re
import secrets
import sqlite3
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from wm_common import color, env, log, server_ssl_context, sha256

ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,32}$")

def say(msg, col=None):
    log("REGISTRY", msg, col)


def iso(ts):
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S") if ts else None

class RegistryDB:
    def __init__(self, path):
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        with self.lock:
            self.conn.execute("""CREATE TABLE IF NOT EXISTS ws(
                                    id TEXT PRIMARY KEY, location TEXT, token_sha TEXT,
                                    token_exp REAL, created REAL, updated REAL, ip TEXT)""")
            self.conn.commit()

    def q(self, sql, args=()):
        with self.lock:
            cur = self.conn.execute(sql, args)
            self.conn.commit()
            return cur.fetchall()

class Registry:
    def __init__(self, args):
        self.args = args
        self.db = RegistryDB(args.db)
        self.api_key = args.api_key

    # ------------------------------------------------------------------ lógica
    def public(self, row):
        ws_id, loc, _sha, exp, created, updated, ip = row
        return {"id": ws_id, "location": loc, "registered": True,
                "token_expires": exp, "token_expires_txt": iso(exp), "token_valid": bool(exp and exp > time.time()),
                "created": iso(created), "updated": iso(updated), "ip": ip}

    def get(self, ws_id):
        rows = self.db.q("SELECT * FROM ws WHERE id=?", (ws_id,))
        return rows[0] if rows else None

    def issue_token(self, ws_id):
        """Genera un token nuevo, guarda su hash y devuelve las credenciales en claro (solo esta vez)."""
        token = secrets.token_urlsafe(32)
        exp = time.time() + self.args.ttl
        self.db.q("UPDATE ws SET token_sha=?, token_exp=?, updated=? WHERE id=?", (sha256(token), exp, time.time(), ws_id))
        row = self.get(ws_id)
        return dict(self.public(row), token=token, ttl=self.args.ttl)

    def register(self, ws_id, location, ip):
        now = time.time()
        new = self.get(ws_id) is None
        if new:
            self.db.q("INSERT INTO ws(id, location, created, updated, ip) VALUES (?,?,?,?,?)",
                      (ws_id, location, now, now, ip))
        else:
            self.db.q("UPDATE ws SET location=?, updated=?, ip=? WHERE id=?", (location, now, ip, ws_id))
        say(f"ALTA {'nueva' if new else '(actualización)'} de {ws_id} en '{location}' desde {ip}", "green")
        return new, self.issue_token(ws_id)

    def validate(self, ws_id, token):
        row = self.get(ws_id)
        if row is None:
            return 404, {"valid": False, "code": "NOT_REGISTERED", "reason": "WS no registrada en WM_Registry"}
        if not row[2] or not secrets.compare_digest(row[2], sha256(token or "")):
            return 401, {"valid": False, "code": "TOKEN_INVALID", "reason": "token incorrecto"}
        if row[3] < time.time():
            return 401, {"valid": False, "code": "TOKEN_EXPIRED", "reason": "token caducado"}
        return 200, {"valid": True, "id": ws_id, "location": row[1], "token_expires": row[3]}

    # ------------------------------------------------------------------ servidor HTTP(S)
    def serve(self):
        reg = self

        class Handler(BaseHTTPRequestHandler):
            server_version = "WM_Registry/2.0"

            def log_message(self, *a):
                pass

            def client_ip(self):
                return (self.headers.get("X-Forwarded-For") or self.client_address[0]).split(",")[0].strip()

            def reported_ip(self, d):
                """IP que comunica la WS (la de su PC). Por el proxy TCP de Railway solo se ve la del proxy."""
                try:
                    return str(ipaddress.ip_address(str(d.get("ip", "")).strip()))
                except ValueError:
                    return self.client_ip()

            def reply(self, code, data):
                body = json.dumps(data, ensure_ascii=False).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)
                col = "green" if code < 300 else ("yellow" if code < 500 else "red")
                say(f"{self.client_ip()} {self.command} {self.path} -> {code}", col if code >= 300 else "gray")

            def body(self):
                n = int(self.headers.get("Content-Length", 0) or 0)
                if not n:
                    return {}
                try:
                    return json.loads(self.rfile.read(n))
                except ValueError:
                    return None

            def authorized(self):
                if reg.api_key and not secrets.compare_digest(self.headers.get("X-API-Key", ""), reg.api_key):
                    self.reply(401, {"error": "API key incorrecta o ausente (cabecera X-API-Key)"})
                    return False
                return True

            def route(self):
                parts = [p for p in self.path.split("?")[0].split("/") if p]
                if parts[:1] != ["api"]:
                    return None
                return parts[1:]

            def do_GET(self):
                r = self.route()
                if r == [] or r is None and self.path in ("/", ""):
                    return self.reply(200, {"service": "WM_Registry", "status": "ok"})
                if not self.authorized():
                    return
                if r == ["ws"]:
                    return self.reply(200, [reg.public(x) for x in reg.db.q("SELECT * FROM ws ORDER BY id")])
                if r and len(r) == 2 and r[0] == "ws":
                    row = reg.get(r[1])
                    return self.reply(200, reg.public(row)) if row else self.reply(404, {"error": "WS no registrada"})
                self.reply(404, {"error": "recurso no encontrado"})

            def do_POST(self):
                if not self.authorized():
                    return
                r, d = self.route(), self.body()
                if d is None:
                    return self.reply(400, {"error": "JSON incorrecto"})
                if r == ["ws"]:
                    return self.alta(d.get("id", ""), d)
                if r and len(r) == 3 and r[0] == "ws" and r[2] == "token":
                    if reg.get(r[1]) is None:
                        return self.reply(404, {"error": "WS no registrada"})
                    say(f"Token renovado para {r[1]} (desde {self.client_ip()})", "cyan")
                    return self.reply(200, reg.issue_token(r[1]))
                if r == ["auth"]:
                    code, res = reg.validate(d.get("id", ""), d.get("token", ""))
                    say(f"Validación de credenciales de {d.get('id')}: {'OK' if res['valid'] else res['reason']}",
                        "green" if res["valid"] else "yellow")
                    return self.reply(code, res)
                self.reply(404, {"error": "recurso no encontrado"})

            def do_PUT(self):
                if not self.authorized():
                    return
                r, d = self.route(), self.body()
                if d is None:
                    return self.reply(400, {"error": "JSON incorrecto"})
                if r and len(r) == 2 and r[0] == "ws":
                    return self.alta(r[1], d)
                self.reply(404, {"error": "recurso no encontrado"})

            def do_DELETE(self):
                if not self.authorized():
                    return
                r = self.route()
                if r and len(r) == 2 and r[0] == "ws":
                    if reg.get(r[1]) is None:
                        return self.reply(404, {"error": "WS no registrada"})
                    reg.db.q("DELETE FROM ws WHERE id=?", (r[1],))
                    say(f"BAJA de {r[1]} (desde {self.client_ip()})", "orange")
                    return self.reply(200, {"id": r[1], "deleted": True})
                self.reply(404, {"error": "recurso no encontrado"})

            def alta(self, ws_id, d):
                loc = str(d.get("location", "")).strip()
                if not ID_RE.match(ws_id or ""):
                    return self.reply(400, {"error": "ID de WS no válido (letras, números, _ . -; máx. 32)"})
                if not loc or "#" in loc:
                    return self.reply(400, {"error": "falta la localización (location) o contiene '#'"})
                new, creds = reg.register(ws_id, loc, self.reported_ip(d))
                self.reply(201 if new else 200, creds)

        srv = ThreadingHTTPServer(("0.0.0.0", self.args.port), Handler)
        if self.args.tls:
            ctx = server_ssl_context(self.args.cert, self.args.key, "WM_Registry")
            srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
        say(f"API REST escuchando en {'https' if self.args.tls else 'http'}://0.0.0.0:{self.args.port}/api  "
            f"(token TTL {self.args.ttl} s)", "green")
        if not self.args.tls:
            say("TLS desactivado: úsalo solo detrás de un proxy HTTPS (p. ej. el dominio público de Railway)",
                "yellow")
        if not self.api_key:
            say("AVISO: REGISTRY_API_KEY no definida: la API no exige autenticación", "red")
        srv.serve_forever()


def main():
    # BD y certificado en el volumen de Railway si lo hay (Railway define RAILWAY_VOLUME_MOUNT_PATH)
    data = env("WM_DATA_DIR", env("RAILWAY_VOLUME_MOUNT_PATH", "."))
    ap = argparse.ArgumentParser(description="WM_Registry - registro de WS (API REST HTTPS)")
    ap.add_argument("--port", type=int, default=int(env("PORT", env("REGISTRY_PORT", 8443))))
    ap.add_argument("--db", default=env("REGISTRY_DB", os.path.join(data, "registry.db")))
    ap.add_argument("--ttl", type=int, default=int(env("TOKEN_TTL", 600)), help="caducidad del token (s)")
    ap.add_argument("--api-key", default=env("REGISTRY_API_KEY"), help="clave que deben enviar los clientes")
    ap.add_argument("--cert", default=env("REGISTRY_CERT", os.path.join(data, "certs", "registry_cert.pem")))
    ap.add_argument("--key", default=env("REGISTRY_KEY", os.path.join(data, "certs", "registry_key.pem")))
    ap.add_argument("--no-tls", dest="tls", action="store_false", default=env("REGISTRY_TLS", "1") != "0",
                    help="servir HTTP plano (solo detrás de un proxy HTTPS)")
    args = ap.parse_args()
    print(color("=" * 64, "cyan"))
    print(color("  WM_Registry", "bold"))
    print(color("=" * 64, "cyan"), flush=True)
    os.makedirs(os.path.dirname(os.path.abspath(args.db)), exist_ok=True)
    say(f"Datos persistentes: BD {os.path.abspath(args.db)} · certificado {os.path.abspath(args.cert)}", "cyan")
    try:
        Registry(args).serve()
    except KeyboardInterrupt:
        say("WM_Registry detenido")

if __name__ == "__main__":
    main()
