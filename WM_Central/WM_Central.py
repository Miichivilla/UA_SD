import argparse
import ipaddress
import json
import os
import secrets
import socket
import sqlite3
import ssl
import sys
import threading
import time
from collections import deque
from datetime import datetime

from wm_common import (T_CMD, T_CTL, T_EVT, T_FO, T_REQ, T_STATE, T_STATUS, ConnectionClosed, Consumer,
                       CryptoError, Fernet, FramedConn, TopicPartition, HttpUnavailable, ProtocolError, client_ssl_context, color, connect_kafka, env,
                       http_json, key_fingerprint, log, new_id, new_key, poll_json, seal, server_ssl_context, sha256,
                       split_msg, unseal)

HEARTBEAT_TIMEOUT = 3.5     # s sin latido del monitor -> DESCONECTADA
START_TIMEOUT = 6           # s esperando START_ACK del engine
MAX_REQ_AGE = 20            # s: peticiones más antiguas (p.ej. enviadas con la Central caída) se rechazan
MAX_CTL_AGE = 30            # s: órdenes de API_Central más antiguas se ignoran
WMW_TIMEOUT = 15            # s sin informes de WM_W -> "WM_W no disponible"
REGISTRY_POLL = 5           # s entre consultas del listado de WM_Registry
GHOST_CONFIRM = 4           # s que la WS debe contradecir a la Central antes de cerrar un riego fantasma


def valid_ip(s):
    """Devuelve la IP si el texto es una IPv4/IPv6 válida; si no, None (no se audita basura)."""
    try:
        return str(ipaddress.ip_address(str(s).strip()))
    except ValueError:
        return None


def owned_consumer(bus, topics, group):
    """Consumidor ASIGNADO directamente a las particiones de 'topics'.
    Con subscribe(), si el proceso anterior se cerró de golpe (Ctrl+C, docker stop), Kafka espera
    ~45s."""
    c = Consumer({"bootstrap.servers": bus.bootstrap, "group.id": group,
                  "enable.auto.commit": True, "auto.offset.reset": "earliest"})
    md = c.list_topics(timeout=10)
    c.assign([TopicPartition(t, p) for t in topics for p in md.topics[t].partitions])
    return c

AVAILABLE, WATERING, LEAK, OUT, DISCONNECTED = "AVAILABLE", "WATERING", "LEAK", "OUT_OF_SERVICE", "DISCONNECTED"
LABEL = {AVAILABLE: "Available", WATERING: "Watering", LEAK: "Leak", OUT: "Out of Service",
         DISCONNECTED: "Disconnected"}
# Fondo de color para el panel de terminal
BG = {AVAILABLE: "\033[42;30m", WATERING: "\033[42;30;5m", LEAK: "\033[41;97m",
      OUT: "\033[48;5;208;30m", DISCONNECTED: "\033[100;97m"}

# Últimos eventos y registros de auditoría (los publica la Central para API_Central / Front)
EVENTS = deque(maxlen=200)
AUDIT = deque(maxlen=200)


def add_event(msg, col=None):
    EVENTS.append({"ts": time.strftime("%H:%M:%S"), "msg": msg, "col": col})


def say(msg, col=None):
    log("CENTRAL", msg, col)
    add_event(msg, col)


# ===========base de datos
class DB:
    def __init__(self, path):
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        with self.lock:
            c = self.conn
            c.execute("""CREATE TABLE IF NOT EXISTS ws(
                            id TEXT PRIMARY KEY, location TEXT, blocked INTEGER DEFAULT 0)""")
            c.execute("""CREATE TABLE IF NOT EXISTS operators(
                            id TEXT PRIMARY KEY, created REAL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS sessions(      -- riegos EN CURSO
                            req_id TEXT PRIMARY KEY, ws TEXT, op TEXT, duration INTEGER, started REAL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS waterings(     -- histórico de riegos terminados
                            req_id TEXT PRIMARY KEY, ws TEXT, op TEXT, volume REAL,
                            duration INTEGER, reason TEXT, ended REAL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS audit(         -- registro de auditoría (Release 2)
                            id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, who TEXT, ip TEXT,
                            action TEXT, description TEXT, params TEXT)""")
            c.commit()
        # columnas nuevas de la Release 2 (se añaden si la BD viene de la Release 1)
        self.add_columns("ws", [("key", "TEXT"), ("revoked", "INTEGER DEFAULT 0"), ("token_sha", "TEXT"),
                                ("token_exp", "REAL"), ("weather_alert", "INTEGER DEFAULT 0"), ("ip", "TEXT")])
        self.add_columns("operators", [("ip", "TEXT"), ("last", "REAL")])

    def add_columns(self, table, cols):
        have = {r[1] for r in self.q(f"PRAGMA table_info({table})")}
        for name, typ in cols:
            if name not in have:
                self.q(f"ALTER TABLE {table} ADD COLUMN {name} {typ}")

    def q(self, sql, args=()):
        with self.lock:
            cur = self.conn.execute(sql, args)
            self.conn.commit()
            return cur.fetchall()


# ============================== auditoría
class Audit:
    """Registro estructurado de eventos: fecha y hora, quién, desde dónde (IP), qué acción y parámetros.
    Se guarda en un fichero JSON Lines (una línea JSON por evento) y en la tabla 'audit' de SQLite."""

    def __init__(self, path, db):
        self.path, self.db = path, db
        self.lock = threading.Lock()

    def __call__(self, action, who="CENTRAL", ip=None, desc="", **params):
        rec = {"ts": datetime.now().isoformat(timespec="seconds"), "who": who or "?", "ip": ip or "-",
               "action": action, "desc": desc, "params": params}
        with self.lock:
            AUDIT.append(rec)
            try:
                with open(self.path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            except OSError as e:
                log("CENTRAL", f"No se pudo escribir el log de auditoría: {e}", "red")
        try:
            self.db.q("INSERT INTO audit(ts, who, ip, action, description, params) VALUES (?,?,?,?,?,?)",
                      (rec["ts"], rec["who"], rec["ip"], action, desc, json.dumps(params, ensure_ascii=False)))
        except sqlite3.Error:
            pass

    def load_recent(self, n=100):
        for ts, who, ip, action, desc, params in reversed(self.db.q(
                "SELECT ts, who, ip, action, description, params FROM audit ORDER BY id DESC LIMIT ?", (n,))):
            AUDIT.append({"ts": ts, "who": who, "ip": ip, "action": action, "desc": desc,
                          "params": json.loads(params or "{}")})


# ============================= estado de una WS
class WS:
    def __init__(self, ws_id, location, blocked=False):
        self.id = ws_id
        self.location = location
        self.blocked = blocked
        self.connected = False
        self.last_seen = 0.0
        self.conn_token = None        # identifica la conexión del monitor activa
        self.health = "OK"            # lo que reporta el monitor: OK / KO
        self.health_reason = ""
        self.session = None           # riego en curso: dict(req_id, op, duration, flow, volume, elapsed)
        self.total = 0.0              # litros totales suministrados (histórico)
        self.key = None               # clave simétrica (Fernet) ÚNICA de esta WS
        self.revoked = False          # claves revocadas: debe reautenticarse desde WM_WS_M
        self.token_sha = None         # hash del último token validado (caché si WM_Registry cae)
        self.token_exp = None         # caducidad de ese token
        self.reg_token_exp = None     # caducidad del token vigente según WM_Registry
        self.registered = None        # True / False según WM_Registry (None = desconocido)
        self.weather_alert = False    # alerta climática de WM_W
        self.crypto_error = ""        # mensajes de la WS que no se pueden descifrar
        self.ip = None                # IP del monitor
        self.last_hb = 0.0            # último latido cifrado del engine (Kafka)
        self.ghost_since = None       # desde cuándo la WS dice no tener el riego que la Central cree en curso
        self.token_expired = False    # el token de WM_Registry ha caducado: la WS empieza desde cero
        self.closed_by_central = False  # WM_Central cerró la conexión (claves revocadas o token caducado)
        self.orig_key = None          # clave real mientras la de la Central está alterada (prueba de cifrado)

    def state(self):
        if not self.connected:
            # si la conexión la ha cerrado la Central (revocación / token caducado) la WS está FUERA DE SERVICIO
            return OUT if self.closed_by_central else DISCONNECTED
        if self.health == "KO":
            return LEAK
        if self.blocked or self.revoked or not self.key or self.crypto_error:
            return OUT
        if self.session:
            return WATERING
        if self.weather_alert:
            return OUT
        return AVAILABLE

    def detail(self):
        """Motivo legible del estado (se ve en el panel y en el Front)."""
        st = self.state()
        if self.registered is False:
            return "Dada de baja en WM_Registry"
        if st == DISCONNECTED:
            return "Registrada: pendiente de autenticación" if not self.key and not self.revoked else ""
        if st == LEAK:
            return self.health_reason
        if self.blocked:
            return "Bloqueada por WM_Central"
        if self.token_expired:
            return "Token caducado: debe registrarse [1] y autenticarse [3] de nuevo desde WM_WS_M"
        if self.revoked:
            return "Claves revocadas: debe reautenticarse desde WM_WS_M"
        if not self.key:
            return "Sin clave de cifrado"
        if self.crypto_error:
            return self.crypto_error
        if self.weather_alert:
            return ("Alerta climática: termina el riego y pasa a fuera de servicio" if self.session
                    else "Alerta climática (WM_W): fuera de servicio")
        return ""


# =================================== Central
class Central:
    def __init__(self, args):
        self.args = args
        self.db = DB(args.db)
        self.audit = Audit(args.audit, self.db)
        self.audit.load_recent()
        self.lock = threading.RLock()
        self.ws = {}
        self.pending = {}         # req_id -> petición esperando START_ACK
        self.interrupted = {}     # req_id -> sesión cortada por fuga/desconexión (falta el END)
        self.bus = None
        self.prev_state = {}      # para auditar los cambios de estado de las WS
        self.reg_ctx = client_ssl_context(args.registry_ca)
        self.registry_up, self.registry_msg = None, ""
        self.weather = {}         # ws_id -> último informe de WM_W
        self.weather_svc = {"ok": None, "msg": "", "ts": 0}   # estado de la conexión WM_W <-> OpenWeather
        self.wmw_up, self.wmw_last, self.wmw_ip = None, 0.0, None
        self.keys_lock = threading.Lock()
        self.keys_mtime = None    # última modificación conocida del fichero de claves
        self.load_from_db()
        self.save_keys_file()     # el fichero de claves se genera a partir de la BD al arrancar

    # ------------------------------------------------------------------ arranque
    def load_from_db(self):
        """Punto 1 de la mecánica: al arrancar se muestran las WS registradas como DESCONECTADAS."""
        for ws_id, loc, blocked, key, revoked, tsha, texp, walert, ip in self.db.q(
                "SELECT id, location, blocked, key, revoked, token_sha, token_exp, weather_alert, ip FROM ws"):
            ws = WS(ws_id, loc, bool(blocked))
            ws.key, ws.revoked, ws.token_sha, ws.token_exp = key, bool(revoked), tsha, texp
            ws.weather_alert, ws.ip = bool(walert), ip
            self.ws[ws_id] = ws
        for ws_id, total in self.db.q("SELECT ws, SUM(volume) FROM waterings GROUP BY ws"):
            if ws_id in self.ws:
                self.ws[ws_id].total = total or 0.0
        # riegos que estaban en curso cuando la Central se paró: siguen en la WS
        for req_id, ws_id, op, dur, _ in self.db.q("SELECT * FROM sessions"):
            if ws_id in self.ws:
                self.ws[ws_id].session = {"req_id": req_id, "op": op, "duration": dur,
                                          "flow": 0.0, "volume": 0.0, "elapsed": 0}
        say(f"Base de datos cargada: {len(self.ws)} WS registradas "
            f"({', '.join(self.ws) or 'ninguna'}). Todas DESCONECTADAS hasta que conecte su monitor.", "cyan")
        self.audit("CENTRAL_ARRANQUE", desc=f"WM_Central iniciada con {len(self.ws)} WS en la BD")

    # ------------------------------------------------------------------ fichero de claves de las WS
    def save_keys_file(self):
        """Vuelca las claves simétricas vigentes a un fichero JSON {ws: clave} (fuera del código).
        Si se edita a mano la clave de una WS, la Central la aplica en caliente (ver load_keys_file)."""
        with self.lock:
            data = {w.id: w.key for w in sorted(self.ws.values(), key=lambda w: w.id) if w.key}
        with self.keys_lock:
            try:
                tmp = self.args.keys + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(data, f, indent=2)
                os.replace(tmp, self.args.keys)
                try:
                    os.chmod(self.args.keys, 0o600)
                except OSError:
                    pass
                self.keys_mtime = os.path.getmtime(self.args.keys)
            except OSError as e:
                log("CENTRAL", f"No se pudo escribir el fichero de claves: {e}", "red")

    def load_keys_file(self):
        """Si el fichero de claves ha cambiado (editado a mano), aplica las claves nuevas SOLO en la Central."""
        with self.keys_lock:
            try:
                mt = os.path.getmtime(self.args.keys)
            except OSError:
                return
            if mt == self.keys_mtime:
                return
            self.keys_mtime = mt
            try:
                with open(self.args.keys, encoding="utf-8") as f:
                    data = json.load(f)
                if not isinstance(data, dict):
                    raise ValueError("se esperaba un objeto {WS: clave}")
            except (OSError, ValueError) as e:
                say(f"Fichero de claves {self.args.keys} no válido: {e}", "red")
                return
        for ws_id, key in data.items():
            with self.lock:
                ws = self.ws.get(ws_id)
                current = ws.key if ws else None
            if not current or not key or key == current:
                continue                     # WS sin clave (revocada / pendiente) o sin cambios
            try:
                Fernet(str(key).encode())
            except (ValueError, TypeError):
                say(f"Fichero de claves: la clave de {ws_id} no es una clave Fernet válida (se ignora)", "red")
                continue
            self.set_central_key(ws_id, str(key), "CENTRAL (fichero de claves)", "local")

    def set_central_key(self, ws_id, key, who="CENTRAL", ip=None):
        """Cambia la clave simétrica de una WS SOLO en la Central (la WS sigue con la suya):
        la comunicación con esa WS falla hasta que las claves vuelvan a coincidir."""
        with self.lock:
            ws = self.ws.get(ws_id)
            if ws is None or not ws.key:
                return
            if ws.orig_key is None:
                ws.orig_key = ws.key
            old_fp = key_fingerprint(ws.key)
            ws.key = key
            restored = key == ws.orig_key
            if restored:
                ws.orig_key = None
            self.save_ws(ws)
        if restored:
            say(f"Clave de {ws_id} RESTAURADA en WM_Central (huella {key_fingerprint(key)})", "green")
        else:
            say(f"*** PRUEBA: clave de {ws_id} CAMBIADA solo en WM_Central (huella {key_fingerprint(key)}): "
                f"la WS no entenderá los mensajes ***", "red")
        self.audit("CLAVE_RESTAURADA" if restored else "CLAVE_MODIFICADA", who=who, ip=ip, ws=ws_id,
                   huella_anterior=old_fp, huella_nueva=key_fingerprint(key))

    def tamper_key(self, ws_id, who="CENTRAL", ip=None):
        """Orden 'clave <WS>': alterna entre una clave distinta (solo en la Central) y la clave real."""
        with self.lock:
            ws = self.ws.get(ws_id)
            key, orig = (ws.key, ws.orig_key) if ws else (None, None)
        if not key:
            say(f"{ws_id} no tiene clave de cifrado: no se puede alterar", "yellow")
            return
        self.set_central_key(ws_id, orig or new_key(), who, ip)
        self.save_keys_file()

    def save_ws(self, ws):
        self.db.q("""INSERT INTO ws(id, location, blocked, key, revoked, token_sha, token_exp, weather_alert, ip)
                     VALUES (?,?,?,?,?,?,?,?,?)
                     ON CONFLICT(id) DO UPDATE SET location=excluded.location, blocked=excluded.blocked,
                        key=excluded.key, revoked=excluded.revoked, token_sha=excluded.token_sha,
                        token_exp=excluded.token_exp, weather_alert=excluded.weather_alert, ip=excluded.ip""",
                  (ws.id, ws.location, int(ws.blocked), ws.key, int(ws.revoked), ws.token_sha, ws.token_exp,
                   int(ws.weather_alert), ws.ip))

    # ------------------------------------------------------------------ Kafka
    def kafka_thread(self):
        self.bus = connect_kafka(self.args.kafka, "wm-central", say)
        threading.Thread(target=self.consume, args=(T_REQ, "wm-central-req"), daemon=True).start()
        threading.Thread(target=self.consume, args=(T_EVT, "wm-central-evt"), daemon=True).start()
        threading.Thread(target=self.consume, args=(T_CTL, None), daemon=True).start()

    def consume(self, topic, group):
        # Consumidor con grupo: si la Central cae, al volver procesa lo que llegó mientras tanto.
        # Las órdenes de API_Central (T_CTL) solo interesan las nuevas: consumidor "tail".
        c = owned_consumer(self.bus, [topic], group) if group else self.bus.tail_consumer([topic])
        while True:
            try:
                m, _ = poll_json(c, 1.0)
                if m:
                    self.on_kafka(topic, m)
            except Exception as e:
                say(f"Error procesando mensaje de Kafka: {e}", "red")

    def cmd(self, ws_id, t, sync=True, quiet=False, **kw):
        """Orden a un Engine por Kafka, CIFRADA con la clave de esa WS."""
        with self.lock:
            ws = self.ws.get(ws_id)
            key = ws.key if ws else None
        if not key:
            if not quiet:
                say(f"No se pudo enviar la orden {t} a {ws_id}: la WS no tiene clave de cifrado", "red")
            return False
        msg = seal(ws_id, key, {"t": t, "ws": ws_id, **kw})
        if not self.bus:
            ok = False
        elif sync:
            ok = self.bus.send_sync(T_CMD, msg, key=ws_id)
        else:
            try:
                self.bus.send(T_CMD, msg, key=ws_id)
                ok = True
            except Exception:
                ok = False
        if not ok and not quiet:
            say(f"No se pudo enviar la orden {t} a {ws_id} (Kafka no disponible)", "red")
        return ok

    def notify_fo(self, op, req_id, t, text, **kw):
        """Mensaje para el operario 'op' (solo lo muestra ese operario). Los FO no van cifrados."""
        if not op or op == "CENTRAL" or op.startswith("WS:") or not self.bus:
            return
        self.bus.send_sync(T_FO, {"t": t, "op": op, "req_id": req_id, "msg": text, **kw}, key=op)

    def on_kafka(self, topic, m):
        if topic == T_CTL:
            return self.on_ctl(m)
        if "enc" in m:                                   # mensaje de una WS: hay que descifrarlo
            ws_id = m.get("ws")
            with self.lock:
                ws = self.ws.get(ws_id)
                key = ws.key if ws else None
            if ws is None:
                return
            try:
                m = unseal(key, m)
            except CryptoError as e:
                return self.crypto_fail(ws_id, str(e))
            self.crypto_ok(ws_id)
        elif topic == T_EVT or m.get("src") == "WS":     # las WS SIEMPRE deben cifrar
            ws_id = m.get("ws", "?")
            say(f"Mensaje SIN CIFRAR de la WS {ws_id} descartado ({m.get('t')})", "red")
            self.audit("MENSAJE_NO_CIFRADO", who=ws_id, desc="mensaje en claro descartado", tipo=m.get("t"))
            return
        t = m.get("t")
        if t == "REQ":
            self.on_request(m)
        elif t in ("PAUSE", "RESUME", "STOP"):
            self.on_control(m)
        elif t in ("PAUSED", "RESUMED"):
            self.on_paused(m)
        elif t in ("START_ACK", "START_NACK"):
            self.on_start_reply(m)
        elif t == "TELEMETRY":
            self.on_telemetry(m)
        elif t == "END":
            self.on_end(m)
        elif t == "HB":
            self.on_hb(m)

    # ------------------------------------------------------------------ cifrado: errores
    def crypto_fail(self, ws_id, err):
        with self.lock:
            ws = self.ws.get(ws_id)
            if not ws or ws.revoked or not ws.key:
                return
            first = not ws.crypto_error
            ws.crypto_error = f"Imposible conectar con WS {ws_id}. Mensajes no comprensibles."
        if first:
            say(ws.crypto_error + f" ({err})", "red")
            self.audit("ERROR_CIFRADO", who=ws_id, ip=ws.ip, desc=ws.crypto_error, error=err)

    def crypto_ok(self, ws_id):
        with self.lock:
            ws = self.ws.get(ws_id)
            if not ws or not ws.crypto_error:
                return
            ws.crypto_error = ""
        say(f"Comunicación cifrada con {ws_id} RESTABLECIDA (claves correctas)", "green")
        self.audit("CIFRADO_RESTABLECIDO", who=ws_id, ip=ws.ip, desc="la WS vuelve a usar la clave correcta")

    def on_hb(self, m):
        ws_id = m.get("ws")
        ghost = False
        with self.lock:
            ws = self.ws.get(ws_id)
            if not ws:
                return
            ws.last_hb = time.time()
            if "req" in m:                       # engines que informan de su riego en el latido
                ghost = self.check_ghost(ws, m.get("req"), bool(m.get("paused")))
        if ghost:
            self.close_ghost(ws_id)
        self.cmd(ws_id, "HB_ACK", sync=False, quiet=True)       # el engine comprueba que entiende a la Central

    def check_ghost(self, ws, req, paused):
        """Compara el riego que la Central cree en curso con el que la WS dice tener en su latido.
        Devuelve True si la WS lleva GHOST_CONFIRM s sin tener ese riego (riego fantasma)."""
        s = ws.session
        if not s:
            ws.ghost_since = None
            return False
        if req == s["req_id"]:
            ws.ghost_since = None
            if paused != bool(s.get("paused")):  # p. ej. la Central se reinició con el riego parado
                s["paused"] = paused
                if paused:
                    s["flow"] = 0.0
            return False
        now = time.time()
        if ws.ghost_since is None:
            ws.ghost_since = now
            return False
        return now - ws.ghost_since >= GHOST_CONFIRM

    def close_ghost(self, ws_id):
        """Riego que solo existe en la Central (p. ej. quedó en la BD de una ejecución anterior):
        se cierra para que la WS vuelva a estar disponible. Si aún llegase su END, se contabiliza igual."""
        with self.lock:
            ws = self.ws.get(ws_id)
            s = ws.session if ws else None
            if not s:
                return
            ws.session, ws.ghost_since = None, None
            self.interrupted[s["req_id"]] = dict(s, ws=ws_id)
            self.db.q("DELETE FROM sessions WHERE req_id=?", (s["req_id"],))
        why = "la WS no tiene ese riego en curso (riego fantasma)"
        say(f"Riego {s['req_id']} en {ws_id} CERRADO por WM_Central: {why}. La WS queda libre", "orange")
        self.audit("RIEGO_FANTASMA_CERRADO", who=ws_id, ip=ws.ip, desc=why, req_id=s["req_id"], operario=s["op"])
        self.notify_fo(s["op"], s["req_id"], "INCIDENT",
                       f"El riego en {ws_id} ya no estaba en curso en la WS: WM_Central lo da por cerrado", ws=ws_id)

    # ------------------------------------------------------------------ peticiones de riego
    def on_request(self, m):
        req_id, op, ws_id = m.get("req_id"), m.get("op", "?"), m.get("ws")
        src, dur, ip = m.get("src", "FO"), int(m.get("duration", 30)), m.get("ip")
        if src == "FO":
            if not self.db.q("SELECT 1 FROM operators WHERE id=?", (op,)):
                self.db.q("INSERT INTO operators(id, created, ip, last) VALUES (?, ?, ?, ?)",
                          (op, time.time(), ip, time.time()))
                say(f"Nuevo operario dado de alta: {op} ({ip or 'IP desconocida'})", "cyan")
                self.audit("FO_ALTA", who=op, ip=ip, desc="nuevo operario de campo")
            else:
                self.db.q("UPDATE operators SET ip=COALESCE(?, ip), last=? WHERE id=?", (ip, time.time(), op))
        else:
            ip = self.ws[ws_id].ip if ws_id in self.ws else ip
        self.audit("SOLICITUD_RIEGO", who=op, ip=ip, desc=f"riego de {dur} s en {ws_id}", req_id=req_id, ws=ws_id,
                   origen=src)
        if time.time() - float(m.get("ts", time.time())) > MAX_REQ_AGE:
            self.deny(req_id, op, ws_id, src, "petición caducada (se envió con WM_Central caída)")
            return
        say(f"Petición {req_id} de {op} para {ws_id} ({dur} s). Comprobando disponibilidad...", "cyan")
        self.start_watering(ws_id, op, dur, req_id, src)

    def start_watering(self, ws_id, op, dur, req_id=None, src="CENTRAL"):
        req_id = req_id or new_id("C")
        with self.lock:
            ws = self.ws.get(ws_id)
            if ws is None:
                return self.deny(req_id, op, ws_id, src, "WS no registrada")
            st = ws.state()
            if st != AVAILABLE:
                extra = f": {ws.detail()}" if ws.detail() else ""
                return self.deny(req_id, op, ws_id, src, f"WS no disponible (estado {LABEL[st]}{extra})")
            if any(p["ws"] == ws_id for p in self.pending.values()):
                return self.deny(req_id, op, ws_id, src, "la WS tiene otra activación pendiente")
            if not self.bus:
                return self.deny(req_id, op, ws_id, src, "WM_Central sin conexión con Kafka")
            self.pending[req_id] = {"ws": ws_id, "op": op, "duration": dur, "src": src, "t0": time.time()}
        self.notify_fo(op, req_id, "INFO", f"WM_Central: {ws_id} disponible. Solicitando autorización a la WS...",
                       ws=ws_id)
        say(f"{ws_id} disponible: enviando START {req_id} a la WS", "cyan")
        if not self.cmd(ws_id, "START", req_id=req_id, op=op, duration=dur):
            with self.lock:
                self.pending.pop(req_id, None)
            self.deny(req_id, op, ws_id, src, "no se pudo contactar con la WS")

    def deny(self, req_id, op, ws_id, src, reason):
        say(f"Riego {req_id} de {op} en {ws_id} DENEGADO: {reason}", "red")
        self.audit("RIEGO_DENEGADO", who=op, desc=reason, req_id=req_id, ws=ws_id)
        self.notify_fo(op, req_id, "DENIED", f"Riego DENEGADO: {reason}", ws=ws_id)
        if src == "WS" and ws_id:
            self.cmd(ws_id, "DENIED", quiet=True, req_id=req_id, reason=reason)

    def on_start_reply(self, m):
        req_id, ws_id = m.get("req_id"), m.get("ws")
        with self.lock:
            p = self.pending.pop(req_id, None)
            if p is None:
                return
            if m["t"] == "START_ACK":
                self.ws[ws_id].session = {"req_id": req_id, "op": p["op"], "duration": p["duration"],
                                          "flow": 0.0, "volume": 0.0, "elapsed": 0}
                self.db.q("INSERT OR REPLACE INTO sessions VALUES (?,?,?,?,?)",
                          (req_id, ws_id, p["op"], p["duration"], time.time()))
        if m["t"] == "START_NACK":
            self.deny(req_id, p["op"], ws_id, p["src"], f"la WS rechazó el inicio: {m.get('reason')}")
            return
        say(f"Riego {req_id} AUTORIZADO en {ws_id} para {p['op']} ({p['duration']} s): electroválvula abierta",
            "green")
        self.audit("RIEGO_INICIADO", who=p["op"], desc=f"electroválvula abierta en {ws_id}", req_id=req_id,
                   ws=ws_id, duracion=p["duration"])
        self.notify_fo(p["op"], req_id, "AUTHORIZED",
                       f"Riego AUTORIZADO en {ws_id} ({p['duration']} s). Electroválvula abierta.", ws=ws_id)

    def on_telemetry(self, m):
        ws_id, req_id = m.get("ws"), m.get("req_id")
        with self.lock:
            ws = self.ws.get(ws_id)
            if not ws or req_id in self.interrupted:
                return
            if ws.session is None or ws.session["req_id"] != req_id:
                ws.session = {"req_id": req_id, "op": "?", "duration": 0, "flow": 0.0, "volume": 0.0, "elapsed": 0}
            s = ws.session
            s.update(flow=m.get("flow", 0.0), volume=m.get("volume", 0.0), elapsed=m.get("elapsed", 0))
            op = s["op"]
        # solo al panel web (en la terminal ya se ve en la tabla, que se repinta cada segundo)
        add_event(f"[{op}] Regando en {ws_id}: {s['flow']:.1f} L/min | {s['volume']:.2f} L acumulados | "
                  f"{s['elapsed']}/{s['duration']} s")
        self.notify_fo(op, req_id, "TELEMETRY", "", ws=ws_id, flow=s["flow"], volume=s["volume"],
                       elapsed=s["elapsed"], duration=s["duration"])

    def on_end(self, m):
        ws_id, req_id = m.get("ws"), m.get("req_id")
        vol, dur, reason, op = float(m.get("volume", 0)), int(m.get("duration", 0)), m.get("reason", "?"), m.get("op")
        with self.lock:
            ws = self.ws.get(ws_id)
            if ws and ws.session and ws.session["req_id"] == req_id:
                op = ws.session["op"] if ws.session["op"] != "?" else op
                ws.session = None
            self.interrupted.pop(req_id, None)
            if self.db.q("SELECT 1 FROM waterings WHERE req_id=?", (req_id,)):
                return                                             # duplicado: ya contabilizado
            self.db.q("DELETE FROM sessions WHERE req_id=?", (req_id,))
            self.db.q("INSERT INTO waterings VALUES (?,?,?,?,?,?,?)", (req_id, ws_id, op, vol, dur, reason, time.time()))
            if ws:
                ws.total += vol
            weather_after = bool(ws and ws.weather_alert)
        say(f"RIEGO FINALIZADO {req_id} en {ws_id} ({reason}): {vol:.2f} L en {dur} s. Operario {op}", "cyan")
        self.audit("RIEGO_FINALIZADO", who=op, desc=f"{vol:.2f} L en {dur} s en {ws_id}", req_id=req_id, ws=ws_id,
                   motivo=reason, litros=round(vol, 2))
        if weather_after:
            say(f"{ws_id}: riego terminado con alerta climática activa → FUERA DE SERVICIO", "orange")
        self.notify_fo(op, req_id, "END", f"Resumen final: {vol:.2f} L en {dur} s (motivo: {reason})",
                       ws=ws_id, volume=vol, duration=dur, reason=reason)

    # ------------------------------------------------------------------ parar / reanudar / finalizar desde el FO
    def on_control(self, m):
        """El operario pide parar (PAUSE), reanudar (RESUME) o finalizar (STOP) uno de SUS riegos."""
        t, req_id, op, ws_id, ip = m.get("t"), m.get("req_id"), m.get("op"), m.get("ws"), m.get("ip")
        txt = {"PAUSE": "parar", "RESUME": "reanudar", "STOP": "finalizar"}[t]
        with self.lock:
            ws = self.ws.get(ws_id)
            s = ws.session if ws else None
            if not s or s["req_id"] != req_id:
                err = "el riego ya no está en curso"
            elif s["op"] != op:
                err = "el riego pertenece a otro operario"
            elif t == "PAUSE" and s.get("paused"):
                err = "el riego ya está parado"
            elif t == "RESUME" and not s.get("paused"):
                err = "el riego no está parado"
            else:
                err = None
        action = {"PAUSE": "SOLICITUD_PARAR_RIEGO", "RESUME": "SOLICITUD_REANUDAR_RIEGO",
                  "STOP": "SOLICITUD_FINALIZAR_RIEGO"}[t]
        self.audit(action, who=op, ip=ip, desc=err or f"{txt} el riego en {ws_id}", req_id=req_id, ws=ws_id)
        if err:
            say(f"{op} no puede {txt} el riego {req_id} en {ws_id}: {err}", "red")
            self.notify_fo(op, req_id, "CTRL_ERR", f"No se puede {txt} el riego: {err}", ws=ws_id)
            return
        say(f"{op} pide {txt} el riego {req_id} en {ws_id}: enviando {t} a la WS", "yellow")
        if t == "STOP":
            self.cmd(ws_id, "STOP", req_id=req_id, reason="FO")     # el END llegará como siempre
        elif not self.cmd(ws_id, t, req_id=req_id):
            self.notify_fo(op, req_id, "CTRL_ERR", f"No se puede {txt} el riego: no se pudo contactar con la WS",
                           ws=ws_id)

    def on_paused(self, m):
        """La WS confirma que ha parado (electroválvula cerrada) o reanudado el riego -> aviso al FO."""
        t, ws_id, req_id = m.get("t"), m.get("ws"), m.get("req_id")
        with self.lock:
            ws = self.ws.get(ws_id)
            if not ws or not ws.session or ws.session["req_id"] != req_id:
                return
            s = ws.session
            s["paused"] = t == "PAUSED"
            if t == "PAUSED":
                s["flow"] = 0.0                      # válvula cerrada: no hay caudal
            op = s["op"]
        if t == "PAUSED":
            say(f"Riego {req_id} en {ws_id} PARADO por {op}: {s['volume']:.2f} L en {s['elapsed']}/{s['duration']} s",
                "yellow")
            self.audit("RIEGO_PARADO", who=op, ip=ws.ip, desc=f"electroválvula cerrada en {ws_id}", req_id=req_id,
                       ws=ws_id, litros=round(s["volume"], 2))
            self.notify_fo(op, req_id, "PAUSED",
                           f"Riego PARADO en {ws_id}. Electroválvula cerrada. Llevaba {s['volume']:.2f} L "
                           f"({s['elapsed']}/{s['duration']} s).", ws=ws_id)
        else:
            say(f"Riego {req_id} en {ws_id} REANUDADO por {op}", "green")
            self.audit("RIEGO_REANUDADO", who=op, ip=ws.ip, desc=f"electroválvula abierta en {ws_id}", req_id=req_id,
                       ws=ws_id)
            self.notify_fo(op, req_id, "RESUMED",
                           f"Riego REANUDADO en {ws_id}. Electroválvula abierta. Quedan "
                           f"{max(0, s['duration'] - s['elapsed'])} s.", ws=ws_id)

    def cut_session(self, ws, why):
        """Fuga o desconexión durante un riego: avisa al FO; el END llegará cuando la WS se recupere."""
        s = ws.session
        if not s:
            return
        ws.session = None
        self.interrupted[s["req_id"]] = dict(s, ws=ws.id)
        say(f"Riego {s['req_id']} en {ws.id} INTERRUMPIDO: {why}", "red")
        self.audit("RIEGO_INTERRUMPIDO", who=ws.id, ip=ws.ip, desc=why, req_id=s["req_id"], operario=s["op"])
        self.notify_fo(s["op"], s["req_id"], "INCIDENT",
                       f"Riego interrumpido en {ws.id}: {why}. Llevaba {s['volume']:.2f} L. "
                       f"El resumen final llegará cuando la WS se recupere.", ws=ws.id)
        self.cmd(ws.id, "STOP", quiet=True, req_id=s["req_id"], reason="FUGA" if "fuga" in why.lower() else "CENTRAL")

    # ------------------------------------------------------------------ órdenes de la Central (punto 11 + R2)
    def order(self, action, target, duration=30, who="CENTRAL", ip=None):
        with self.lock:
            targets = list(self.ws) if str(target).upper() == "ALL" else [target]
        for ws_id in targets:
            if ws_id not in self.ws:
                say(f"La WS {ws_id} no existe", "red")
                continue
            if action == "start":
                self.start_watering(ws_id, "CENTRAL", int(duration))
            elif action == "block":
                with self.lock:
                    self.ws[ws_id].blocked = True
                    self.db.q("UPDATE ws SET blocked=1 WHERE id=?", (ws_id,))
                self.cmd(ws_id, "BLOCK", quiet=True)
                say(f"{ws_id} BLOQUEADA: Out of Service", "orange")
                self.audit("WS_BLOQUEADA", who=who, ip=ip, desc=f"{ws_id} bloqueada", ws=ws_id)
            elif action == "activate":
                with self.lock:
                    self.ws[ws_id].blocked = False
                    self.db.q("UPDATE ws SET blocked=0 WHERE id=?", (ws_id,))
                self.cmd(ws_id, "ACTIVATE", quiet=True)
                say(f"{ws_id} ACTIVADA", "green")
                self.audit("WS_ACTIVADA", who=who, ip=ip, desc=f"{ws_id} activada", ws=ws_id)
            elif action == "revoke":
                self.revoke(ws_id, who, ip)
            elif action == "tamper":
                self.tamper_key(ws_id, who, ip)

    def revoke(self, ws_id, who="CENTRAL", ip=None, why="restauración de claves solicitada"):
        """Restaurar (revocar) las claves de una WS: se borra su clave y queda FUERA DE SERVICIO
        hasta que WM_WS_M se vuelva a autenticar desde su menú."""
        with self.lock:
            ws = self.ws.get(ws_id)
            if ws is None:
                return
            fp = key_fingerprint(ws.key)
            if ws.session:
                self.cut_session(ws, "claves revocadas por WM_Central")      # STOP aún con la clave antigua
            ws.key, ws.revoked, ws.crypto_error, ws.orig_key = None, True, "", None
            self.save_ws(ws)
        self.save_keys_file()
        say(f"CLAVES REVOCADAS de {ws_id} ({why}). La WS queda FUERA DE SERVICIO hasta que se reautentique",
            "orange")
        self.audit("CLAVES_REVOCADAS", who=who, ip=ip, desc=why, ws=ws_id, huella_clave_borrada=fp)

    def expire_token(self, ws_id):
        """El token con el que se autenticó la WS ha caducado: se borra su clave y se cierra la conexión con
        su monitor. La WS empieza desde cero: alta en WM_Registry [1] y autenticación en WM_Central [3]."""
        with self.lock:
            ws = self.ws.get(ws_id)
            if ws is None or ws.token_expired:
                return
            fp = key_fingerprint(ws.key)
            if ws.session:
                self.cut_session(ws, "token de la WS caducado")              # STOP aún con la clave antigua
            ws.key, ws.token_expired, ws.crypto_error, ws.orig_key, ws.token_sha = None, True, "", None, None
            self.save_ws(ws)
        self.save_keys_file()
        say(f"TOKEN CADUCADO de {ws_id}: se borra su clave y se cierra la conexión. "
            f"Debe registrarse y autenticarse de nuevo", "orange")
        self.audit("TOKEN_CADUCADO", who=ws_id, ip=ws.ip, desc="token de WM_Registry caducado: la WS empieza desde cero",
                   huella_clave_borrada=fp)

    # ---------------------------- API_Central -> Central (Kafka)
    def on_ctl(self, m):
        if time.time() - float(m.get("ts", time.time())) > MAX_CTL_AGE:
            return
        t = m.get("t")
        if t == "ORDER" and m.get("action") in ("start", "block", "activate", "revoke", "tamper"):
            say(f"Orden '{m['action']}' sobre {m.get('ws')} recibida desde {m.get('who', 'FRONT')} "
                f"({m.get('ip') or '-'})", "cyan")
            threading.Thread(target=self.order, daemon=True,
                             args=(m["action"], m.get("ws", ""), m.get("duration", 30),
                                   m.get("who", "FRONT"), m.get("ip"))).start()
        elif t == "WEATHER":
            self.on_weather(m)
        elif t == "WEATHER_DEL":
            self.on_weather(dict(m, alert=False, deleted=True))
        elif t == "WEATHER_SVC":
            self.on_weather_svc(m)

    def mark_wmw(self, ip):
        self.wmw_last, self.wmw_ip = time.time(), ip or self.wmw_ip
        if not self.wmw_up:
            self.wmw_up = True
            say(f"WM_W (oficina meteorológica) conectado ({ip or '-'})", "green")
            self.audit("WM_W_CONECTADO", who="WM_W", ip=ip)

    def on_weather(self, m):
        ws_id, ip = m.get("ws"), m.get("ip")
        self.mark_wmw(ip)
        alert = m.get("alert")                    # True / False / None (None = no se pudo determinar)
        info = {"ws": ws_id, "city": m.get("city"), "temp": m.get("temp"), "desc": m.get("desc"),
                "reason": m.get("reason", ""), "error": m.get("error", ""), "ts": time.time()}
        change = False
        with self.lock:
            if m.get("deleted"):
                self.weather.pop(ws_id, None)
            else:
                prev = self.weather.get(ws_id, {})
                info["alert"] = prev.get("alert", False) if alert is None else bool(alert)
                self.weather[ws_id] = info
            ws = self.ws.get(ws_id)
            if ws and alert is not None and bool(alert) != ws.weather_alert:
                change, ws.weather_alert = True, bool(alert)
                self.save_ws(ws)
                watering = ws.session is not None
        if not change:
            return
        where = f"{info['city']}: {info['temp']} ºC, {info['desc']}" if info.get("city") else "sin localización"
        if alert:
            say(f"ALERTA CLIMÁTICA en {ws_id} ({where} · {info['reason']}). Enviando PARADA a la WS", "red")
            if watering:
                say(f"{ws_id}: el riego en curso finalizará con normalidad y después pasará a FUERA DE SERVICIO",
                    "orange")
            self.cmd(ws_id, "WEATHER_ALERT", quiet=True, reason=info["reason"])
            self.audit("ALERTA_CLIMATICA", who="WM_W", ip=ip, desc=info["reason"], ws=ws_id, ciudad=info["city"],
                       temperatura=info["temp"])
        else:
            say(f"Alerta climática CANCELADA en {ws_id} ({where}): WS restaurada", "green")
            self.cmd(ws_id, "WEATHER_OK", quiet=True)
            self.audit("ALERTA_CLIMATICA_CANCELADA", who="WM_W", ip=ip, ws=ws_id, ciudad=info["city"],
                       temperatura=info["temp"])

    def on_weather_svc(self, m):
        self.mark_wmw(m.get("ip"))
        ok, msg = bool(m.get("ok")), m.get("msg", "")
        if ok != self.weather_svc["ok"]:
            if ok:
                say("Conexión de WM_W con OpenWeather disponible", "green")
            else:
                say(f"Imposible acceder al clima. Conexión con OpenWeather no disponible ({msg})", "red")
                self.audit("ERROR_OPENWEATHER", who="WM_W", ip=m.get("ip"), desc=msg)
        self.weather_svc = {"ok": ok, "msg": msg, "ts": time.time()}

    # ----------------------------------- WM_Registry (REST sobre HTTPS)
    def registry(self, method, path, body=None):
        return http_json(method, self.args.registry.rstrip("/") + path, body,
                         headers={"X-API-Key": self.args.registry_key or ""}, timeout=4, ssl_ctx=self.reg_ctx)

    def set_registry(self, up, msg=""):
        self.registry_msg = msg
        if up != self.registry_up:
            if up:
                say(f"Conectado con WM_Registry ({self.args.registry})", "green")
            else:
                say(f"WM_Registry no responde ({msg})", "red")
                self.audit("ERROR_REGISTRY", desc="WM_Registry no responde", error=msg)
            self.registry_up = up

    def validate_token(self, ws_id, token):
        """Devuelve (ok, código, motivo, localización, caducidad)."""
        try:
            code, d = self.registry("POST", "/api/auth", {"id": ws_id, "token": token})
        except HttpUnavailable as e:
            self.set_registry(False, str(e))
            with self.lock:
                ws = self.ws.get(ws_id)
                cached = (ws and ws.token_sha and secrets.compare_digest(ws.token_sha, sha256(token))
                          and (ws.token_exp or 0) > time.time())
            if cached:
                say(f"WM_Registry no responde: credenciales de {ws_id} validadas con la caché de WM_Central", "yellow")
                return True, "OK", "", ws.location, ws.token_exp
            return False, "REGISTRY_DOWN", "WM_Registry no responde: imposible validar las credenciales", None, None
        if code in (200, 401, 404):
            self.set_registry(True)
        else:
            self.set_registry(False, f"HTTP {code}: {d.get('error', '')}")
        if code == 200 and d.get("valid"):
            return True, "OK", "", d.get("location"), d.get("token_expires")
        return False, d.get("code", "DENIED"), d.get("reason") or d.get("error") or f"HTTP {code}", None, None

    def registry_loop(self):
        """Sincroniza las altas y bajas de WM_Registry (para el panel y para expulsar a las WS dadas de baja)."""
        while True:
            try:
                code, data = self.registry("GET", "/api/ws")
                if code != 200 or not isinstance(data, list):
                    raise HttpUnavailable(f"HTTP {code}: {data.get('error', '') if isinstance(data, dict) else ''}")
            except HttpUnavailable as e:
                self.set_registry(False, str(e))
                time.sleep(REGISTRY_POLL)
                continue
            self.set_registry(True)
            reg = {x["id"]: x for x in data}
            with self.lock:
                for ws_id, x in reg.items():
                    ws = self.ws.get(ws_id)
                    if ws is None:
                        ws = self.ws[ws_id] = WS(ws_id, x.get("location", ""))
                        ws.weather_alert = self.weather.get(ws_id, {}).get("alert", False)
                        self.save_ws(ws)
                        say(f"Nueva WS dada de alta en WM_Registry: {ws_id} ({ws.location}). "
                            f"Pendiente de autenticación", "cyan")
                    elif not ws.connected and x.get("location") and x["location"] != ws.location:
                        ws.location = x["location"]
                        self.save_ws(ws)
                    ws.registered, ws.reg_token_exp = True, x.get("token_expires")
                for ws in list(self.ws.values()):
                    if ws.id in reg:
                        continue
                    if ws.registered is not False:
                        ws.registered = False
                        say(f"{ws.id} dada de BAJA en WM_Registry", "orange")
                        self.audit("WS_BAJA", who=ws.id, ip=ws.ip, desc="la WS ya no está en WM_Registry")
                        if ws.key:
                            self.revoke(ws.id, "WM_Registry", None, "baja en WM_Registry")
                    if not ws.connected:
                        if ws.session:               # riego pendiente de una WS que ya no existe: se descarta
                            req = ws.session["req_id"]
                            self.db.q("DELETE FROM sessions WHERE req_id=?", (req,))
                            say(f"Riego pendiente {req} de {ws.id} descartado: la WS ya no está registrada", "gray")
                            self.audit("RIEGO_FANTASMA_CERRADO", who=ws.id, ip=ws.ip,
                                       desc="WS dada de baja con un riego pendiente", req_id=req)
                        del self.ws[ws.id]
                        self.db.q("DELETE FROM ws WHERE id=?", (ws.id,))
            time.sleep(REGISTRY_POLL)

    # -------------------------------------- sockets SEGUROS (TLS) con los monitores
    def socket_server(self):
        ctx = server_ssl_context(self.args.cert, self.args.key, "WM_Central")
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("0.0.0.0", self.args.port))
        srv.listen(50)
        say(f"Servidor de sockets SEGUROS (TLS) escuchando en el puerto {self.args.port}", "green")
        while True:
            conn, addr = srv.accept()
            # servidor CONCURRENTE: un hilo por monitor
            threading.Thread(target=self.handle_monitor, args=(conn, addr, ctx), daemon=True).start()

    def handle_monitor(self, raw, addr, ctx):
        try:
            raw.settimeout(10)
            sock = ctx.wrap_socket(raw, server_side=True)      # handshake TLS
        except (ssl.SSLError, OSError) as e:
            say(f"Conexión rechazada desde {addr[0]}: no establece un canal seguro TLS ({e.__class__.__name__})",
                "red")
            self.audit("CONEXION_NO_SEGURA", ip=addr[0], desc="handshake TLS fallido", error=str(e))
            raw.close()
            return
        fc = FramedConn(sock, addr)
        token = object()
        ws_id = None
        ip = addr[0]
        why = "conexión con el monitor cerrada"
        try:
            while True:
                m = split_msg(fc.recv(timeout=10))
                code = m[0]
                if code == "AUTH" and len(m) >= 2:
                    rid, tok = m[1], (m[2] if len(m) > 2 else "")
                    # la WS informa de la IP de su PC (por el proxy TCP de Railway solo se ve la del proxy)
                    ip = valid_ip(m[3]) if len(m) > 3 else None
                    ip = ip or addr[0]
                    if ws_id and rid != ws_id:
                        fc.send("DENIED#PROTOCOL#esta conexión ya pertenece a otra WS")
                        continue
                    reply = self.authenticate(rid, tok, ip, token, addr[0])
                    if reply.startswith("OK"):
                        ws_id = rid
                    fc.send(reply)
                elif code == "STATUS" and ws_id and len(m) >= 3:
                    self.on_health(ws_id, token, m[2], m[3] if len(m) > 3 else "")
                    ws = self.ws[ws_id]
                    if ws.token_expired:
                        # se avisa al monitor y se CIERRA la conexión: debe registrarse y autenticarse de nuevo
                        ws.closed_by_central = True
                        why = "conexión cerrada por WM_Central (token caducado)"
                        fc.send("EXPIRED#Token de WM_Registry caducado: registre y autentique de nuevo la WS")
                        return
                    if ws.revoked or not ws.key:
                        # se avisa al monitor y se CIERRA la conexión: debe volver a autenticarse desde su menú
                        ws.closed_by_central = True
                        why = "conexión cerrada por WM_Central (claves revocadas)"
                        fc.send("REVOKED#Claves revocadas por WM_Central")
                        return
                    else:
                        fc.send(f"ACK#{int(ws.blocked)}#{int(ws.weather_alert)}")
                elif code == "FIN":
                    return
                else:
                    fc.send("ERROR#mensaje no reconocido o WS no autenticada")
        except (ConnectionClosed, ProtocolError, OSError) as e:
            if ws_id:
                say(f"Conexión con el monitor de {ws_id} perdida ({e.__class__.__name__})", "red")
        finally:
            fc.close()
            if ws_id:
                self.set_disconnected(ws_id, token, why)

    def authenticate(self, rid, tok, ip, conn_token, peer=None):
        """AUTH#id#token: valida el token en WM_Registry y entrega la clave simétrica ÚNICA de la WS."""
        with self.lock:
            ws = self.ws.get(rid)
            dup = (ws and ws.connected and ws.conn_token is not conn_token
                   and time.time() - ws.last_seen < HEARTBEAT_TIMEOUT)
        if dup:
            reason = "ya hay un monitor activo con ese ID"
            say(f"[AUTH] WS {rid} DENEGADA desde {ip}: {reason}", "red")
            self.audit("AUTENTICACION_FALLIDA", who=rid, ip=ip, desc=reason, codigo="DUPLICATE", ip_conexion=peer)
            return f"DENIED#DUPLICATE#{reason}"
        ok, code, reason, loc, exp = self.validate_token(rid, tok)
        if not ok:
            say(f"[AUTH] WS {rid} DENEGADA desde {ip}: {reason}", "red")
            self.audit("AUTENTICACION_FALLIDA", who=rid, ip=ip, desc=reason, codigo=code, ip_conexion=peer)
            return f"DENIED#{code}#{reason}"
        with self.lock:
            ws = self.ws.get(rid)
            if ws is None:
                ws = self.ws[rid] = WS(rid, loc or "")
                ws.weather_alert = self.weather.get(rid, {}).get("alert", False)
            new_key_issued = not ws.key or ws.revoked
            if new_key_issued:
                ws.key = new_key()
            ws.revoked, ws.crypto_error, ws.registered = False, "", True
            ws.token_expired, ws.closed_by_central, ws.orig_key = False, False, None
            ws.location = loc or ws.location
            ws.token_sha, ws.token_exp, ws.ip = sha256(tok), exp, ip
            if ws.conn_token is not conn_token:
                ws.connected, ws.last_seen, ws.conn_token = True, time.time(), conn_token
                ws.health, ws.health_reason = "KO", "esperando al engine"
            self.save_ws(ws)
            reply = f"OK#{rid}#{ws.location}#{int(ws.blocked)}#{int(ws.weather_alert)}#{ws.key}"
        if new_key_issued:
            self.save_keys_file()
        say(f"[AUTH] WS {rid} autenticada (monitor {ip}). "
            f"{'Clave simétrica NUEVA' if new_key_issued else 'Clave simétrica vigente'} entregada "
            f"(huella {key_fingerprint(ws.key)})", "green")
        self.audit("AUTENTICACION_OK", who=rid, ip=ip, desc="credenciales de WM_Registry válidas",
                   clave_nueva=new_key_issued, huella_clave=key_fingerprint(ws.key), ip_conexion=peer)
        return reply

    def on_health(self, ws_id, token, health, reason):
        with self.lock:
            ws = self.ws[ws_id]
            if ws.conn_token is not token:
                return
            ws.last_seen = time.time()
            ws.connected = True
            old, old_reason = ws.health, ws.health_reason
            ws.health, ws.health_reason = health, reason
            if old != health or (health == "KO" and old_reason != reason):
                if health == "KO" and reason == "esperando al engine":
                    say(f"{ws_id}: monitor conectado, esperando a su engine", "yellow")
                elif health == "KO":
                    say(f"*** {ws_id}: AVERÍA/FUGA reportada por el monitor ({reason}) ***", "red")
                    self.audit("FUGA_AVERIA", who=ws_id, ip=ws.ip, desc=reason)
                    self.cut_session(ws, f"fuga/avería detectada ({reason})")
                elif old_reason == "esperando al engine":
                    say(f"{ws_id}: monitor y engine conectados → WS DISPONIBLE", "green")
                else:
                    say(f"{ws_id}: avería resuelta, WS operativa", "green")
                    self.audit("AVERIA_RESUELTA", who=ws_id, ip=ws.ip)

    def set_disconnected(self, ws_id, token, why):
        with self.lock:
            ws = self.ws.get(ws_id)
            if not ws or ws.conn_token is not token or not ws.connected:
                return
            ws.connected = False
            ws.conn_token = None
            say(f"{ws_id} DESCONECTADA: {why}", "gray")
            self.audit("WS_DESCONECTADA", who=ws_id, ip=ws.ip, desc=why)
            self.cut_session(ws, "WS desconectada de WM_Central")

    # ------------------------------------------------------------------ hilos periódicos
    def watchdog(self):
        last_panel = None
        while True:
            time.sleep(1)
            now = time.time()
            with self.lock:
                for ws in list(self.ws.values()):
                    if ws.connected and now - ws.last_seen > HEARTBEAT_TIMEOUT:
                        self.set_disconnected(ws.id, ws.conn_token, "sin latidos del monitor")
                # tokens caducados de las WS conectadas: la WS empieza desde cero
                tok_expired = [ws.id for ws in self.ws.values()
                               if ws.connected and ws.key and not ws.token_expired
                               and ws.token_exp and ws.token_exp < now]
                expired = [(r, p) for r, p in self.pending.items() if now - p["t0"] > START_TIMEOUT]
                for r, _ in expired:
                    self.pending.pop(r)
                changes = []
                for ws in self.ws.values():                       # auditoría de cambios de situación
                    st = ws.state()
                    prev = self.prev_state.get(ws.id)
                    if prev != st:
                        self.prev_state[ws.id] = st
                        if prev is not None:
                            changes.append((ws.id, ws.ip, prev, st, ws.detail()))
            for ws_id in tok_expired:
                self.expire_token(ws_id)
            self.load_keys_file()                                 # ¿se ha editado a mano el fichero de claves?
            for ws_id, ip, prev, st, det in changes:
                extra = {"detalle": det} if det else {}
                self.audit("CAMBIO_ESTADO_WS", who=ws_id, ip=ip, desc=f"{LABEL[prev]} -> {LABEL[st]}", **extra)
            for r, p in expired:
                self.deny(r, p["op"], p["ws"], p["src"], "la WS no responde")
                self.cmd(p["ws"], "STOP", quiet=True, req_id=r, reason="CENTRAL")
            if self.wmw_up and now - self.wmw_last > WMW_TIMEOUT:
                self.wmw_up = False
                say("WM_W no disponible: sin informes meteorológicos (se mantienen las últimas alertas)", "red")
                self.audit("ERROR_WM_W", who="WM_W", ip=self.wmw_ip, desc="WM_W no envía informes")
            # latido para FO (saben que la Central vive) + lista de WS; foto completa para API_Central
            if self.bus:
                try:
                    self.bus.send(T_STATUS, {"t": "STATUS", "ws": self.snapshot()})
                    self.bus.send(T_STATE, self.full_state())
                except Exception:
                    pass
            panel = self.panel_text()
            if panel != last_panel:
                last_panel = panel
                print(panel, flush=True)

    def snapshot(self):
        with self.lock:
            out = []
            for ws in sorted(self.ws.values(), key=lambda w: w.id):
                st = ws.state()
                s = ws.session or {}
                label = "Paused" if st == WATERING and s.get("paused") else LABEL[st]
                # localización actual: la que usa WM_W (se puede cambiar en caliente desde su menú);
                # si WM_W no ha informado, la del alta en WM_Registry
                wt = self.weather.get(ws.id) or {}
                loc = wt.get("city") or ws.location
                out.append({"id": ws.id, "location": loc, "reg_location": ws.location, "state": st, "label": label,
                            "flow": s.get("flow", 0.0), "volume": s.get("volume", 0.0),
                            "op": s.get("op", ""), "elapsed": s.get("elapsed", 0),
                            "duration": s.get("duration", 0), "total": round(ws.total, 2),
                            "reason": ws.health_reason if st == LEAK else "",
                            "health": ws.health if ws.connected else None, "blocked": ws.blocked,
                            "detail": ws.detail(), "registered": ws.registered, "ip": ws.ip,
                            "authenticated": bool(ws.key), "revoked": ws.revoked,
                            "key_fp": key_fingerprint(ws.key), "key_tampered": ws.orig_key is not None,
                            "token_expired": ws.token_expired,
                            "token_exp": ws.reg_token_exp or ws.token_exp,
                            "crypto_error": ws.crypto_error, "weather_alert": ws.weather_alert,
                            "weather": self.weather.get(ws.id)})
            return out

    def operators(self):
        with self.lock:
            active = {ws.session["op"]: ws.id for ws in self.ws.values() if ws.session}
        out = []
        for op, created, ip, last in self.db.q("SELECT id, created, ip, last FROM operators ORDER BY id"):
            out.append({"id": op, "ip": ip, "created": created, "last": last, "watering": active.get(op),
                        "active": bool(last and time.time() - last < 300) or op in active})
        return out

    def full_state(self):
        """Todo lo que API_Central necesita para responder a sus GET (se publica cada segundo)."""
        with self.lock:
            weather = sorted(self.weather.values(), key=lambda w: w.get("ws") or "")
        return {"t": "STATE", "kafka": True, "ws": self.snapshot(), "operators": self.operators(),
                "waterings": self.recent_waterings(), "events": list(EVENTS)[-100:], "audit": list(AUDIT)[-80:],
                "weather": weather, "openweather": self.weather_svc,
                "wm_w": {"up": self.wmw_up, "last": self.wmw_last, "ip": self.wmw_ip},
                "registry": {"up": self.registry_up, "msg": self.registry_msg, "url": self.args.registry}}

    def recent_waterings(self, n=15):
        """Riegos en curso (tabla sessions) + últimos terminados (tabla waterings) para el panel web."""
        with self.lock:
            live = {ws.session["req_id"]: ws.session["volume"] for ws in self.ws.values() if ws.session}
            cut = set(self.interrupted)
        rows = []
        for req, ws_id, op, _dur, started in self.db.q("SELECT req_id, ws, op, duration, started FROM sessions"):
            rows.append({"ts": started, "ws": ws_id, "op": op, "volume": live.get(req, 0.0), "reason": "",
                         "state": "INTERRUMPIDO" if req in cut else "ACTIVE"})
        for _req, ws_id, op, vol, _dur, reason, ended in self.db.q(
                "SELECT * FROM waterings ORDER BY ended DESC LIMIT ?", (n,)):
            rows.append({"ts": ended, "ws": ws_id, "op": op, "volume": vol, "reason": reason, "state": "FINALIZADO"})
        rows.sort(key=lambda r: r["ts"] or 0, reverse=True)
        return rows[:n]

    def panel_text(self):
        rows = self.snapshot()
        ok = lambda v: "OK" if v else ("CAÍDO" if v is False else "...")
        ow = self.weather_svc["ok"]
        lines = ["", color("=" * 100, "cyan"),
                 color(f"  WM_CENTRAL · Kafka: {'OK' if self.bus else 'CAÍDO'} · Sockets TLS: {self.args.port}"
                       f" · Registry: {ok(self.registry_up)} · WM_W: {ok(self.wmw_up)}"
                       f" · OpenWeather: {ok(ow)}", "bold"),
                 color("=" * 100, "cyan"),
                 f"  {'ID':<12}{'UBICACIÓN':<16}{'ESTADO':<16}{'DETALLE':<32}{'TOTAL':>10}  OPERARIO"]
        for r in rows:
            if r["state"] == WATERING and r["label"] == "Paused":
                detail = f"PARADO · {r['volume']:.2f} L · {r['elapsed']}/{r['duration']} s"
            elif r["state"] == WATERING:
                detail = f"{r['flow']:.1f} L/m · {r['volume']:.2f} L · {r['elapsed']}/{r['duration']} s"
            else:
                detail = r["detail"] or ("clave " + r["key_fp"] if r["key_fp"] else "")
            txt = (f"  {r['id']:<12}{r['location'][:15]:<16}{r['label']:<16}{detail[:31]:<32}"
                   f"{r['total']:>8.2f} L  {r['op']}")
            lines.append(f"{BG[r['state']]}{txt:<100}\033[0m")
        if not rows:
            lines.append("  (no hay WS registradas: dalas de alta en WM_Registry desde WM_WS_M)")
        lines.append(color("  Órdenes desde el Front o aquí: regar <WS> <s> · bloquear <WS|ALL> · "
                           "activar <WS|ALL> · revocar <WS> · clave <WS> (alterar/restaurar)", "gray"))
        return "\n".join(lines)

    # ------------------------------------------------------------------ órdenes por teclado (si hay terminal)
    def console(self):
        if not sys.stdin or not sys.stdin.isatty():
            return
        names = {"regar": "start", "bloquear": "block", "activar": "activate", "revocar": "revoke",
                 "restaurar": "revoke", "clave": "tamper"}
        while True:
            try:
                parts = input().strip().split()
            except (EOFError, KeyboardInterrupt):
                return
            if len(parts) >= 2 and parts[0].lower() in names:
                dur = parts[2] if len(parts) > 2 and parts[2].isdigit() else 30
                self.order(names[parts[0].lower()], parts[1], dur, "CENTRAL (consola)", "local")
            elif parts:
                say("Órdenes: regar <WS> <s> · bloquear <WS|ALL> · activar <WS|ALL> · revocar <WS> · "
                    "clave <WS> (alterar/restaurar la clave solo en la Central)", "gray")


def main():
    data = env("WM_DATA_DIR", env("RAILWAY_VOLUME_MOUNT_PATH", "."))
    ap = argparse.ArgumentParser(description="WM_Central - Central de WaterManagement")
    ap.add_argument("--port", type=int, default=int(env("WM_PORT", 5050)), help="puerto de sockets TLS para los WM_WS_M")
    ap.add_argument("--kafka", default=env("KAFKA_BOOTSTRAP", "localhost:9092"), help="host:puerto del broker Kafka")
    ap.add_argument("--db", default=env("WM_DB", os.path.join(data, "wmcentral.db")), help="fichero SQLite")
    ap.add_argument("--registry", default=env("REGISTRY_URL", "https://localhost:8443"), help="URL de WM_Registry")
    ap.add_argument("--registry-key", default=env("REGISTRY_API_KEY"), help="API key de WM_Registry")
    ap.add_argument("--registry-ca", default=env("REGISTRY_CA"), help="certificado de WM_Registry para verificarlo")
    ap.add_argument("--cert", default=env("CENTRAL_CERT", os.path.join(data, "certs", "central_cert.pem")), help="certificado TLS")
    ap.add_argument("--key", default=env("CENTRAL_KEY", os.path.join(data, "certs", "central_key.pem")), help="clave privada TLS")
    ap.add_argument("--audit", default=env("WM_AUDIT", os.path.join(data, "audit.log")), help="fichero del log de auditoría")
    ap.add_argument("--keys", default=env("WM_KEYS_FILE", os.path.join(data, "claves_ws.json")),
                    help="fichero con las claves simétricas de las WS (editable en caliente)")
    args = ap.parse_args()

    print(color("=" * 64, "cyan"))
    print(color("  WM_Central · WaterManagement", "bold"))
    print(color("=" * 64, "cyan"), flush=True)
    os.makedirs(os.path.dirname(os.path.abspath(args.db)), exist_ok=True)
    say(f"Fichero de claves de las WS: {os.path.abspath(args.keys)} (si se edita, se aplica en caliente)", "cyan")
    say(f"Datos persistentes: BD {os.path.abspath(args.db)} · auditoría {os.path.abspath(args.audit)} · "
        f"certificado {os.path.abspath(args.cert)}", "cyan")
    c = Central(args)
    for t in (c.socket_server, c.kafka_thread, c.watchdog, c.registry_loop):
        threading.Thread(target=t, daemon=True).start()
    try:
        c.console()
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        say("WM_Central detenida")


if __name__ == "__main__":
    main()
