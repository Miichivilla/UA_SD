import argparse
import json
import os
import random
import sys
import termios
import threading
import time
import tty

# Las utilidades comunes (tramas de sockets, Kafka, cifrado, colores...) están en wm_common.py
from wm_common import (ConnectionClosed, CryptoError, KafkaBus, ProtocolError, T_CMD, T_EVT, T_REQ,
                       color, connect, env, key_fingerprint, log, new_id, new_key, parse_hostport, poll_json,
                       seal, split_msg, unseal)

HB_EVERY = 2          # s entre latidos cifrados del engine a la Central (por Kafka)
HB_TIMEOUT = 7        # s sin ninguna respuesta descifrable de la Central -> mensajes no comprensibles


def read_key():
    """Espera una tecla (sin Enter) y restaura el terminal. '' si stdin se cierra."""
    fd = sys.stdin.fileno()
    old = termios.tcgetattr(fd)
    try:
        tty.setcbreak(fd)
        return sys.stdin.read(1)
    finally:
        termios.tcsetattr(fd, termios.TCSADRAIN, old)

REASON_TXT = {"TIEMPO": "tiempo cumplido", "MANUAL_WS": "finalizado desde la WS", "FUGA": "fuga/avería",
              "BLOQUEO": "bloqueada por Central", "MONITOR": "monitor caído", "CENTRAL": "parada por Central",
              "FO": "finalizado por el operario",
              "INTERRUMPIDO": "engine interrumpido"}

class Outbox:
    """Cola persistente de eventos críticos (resúmenes finales) pendientes de entregar a Kafka."""

    def __init__(self):
        self.path = None
        self.items = []
        self.lock = threading.Lock()

    def open(self, path):
        with self.lock:
            self.path = path
            if os.path.exists(path):
                with open(path) as f:
                    self.items = [json.loads(l) for l in f if l.strip()]

    def _save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            for it in self.items:
                f.write(json.dumps(it) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)

    def add(self, ev):
        with self.lock:
            self.items.append(ev)
            self._save()

    def pending(self):
        with self.lock:
            return list(self.items)

    def done(self, ev):
        with self.lock:
            if ev in self.items:
                self.items.remove(ev)
                self._save()

class Engine:
    def __init__(self, args):
        self.args = args
        self.mhost, self.mport = parse_hostport(args.monitor)
        self.kafka = args.kafka
        os.makedirs(args.data_dir, exist_ok=True)
        self.lock = threading.RLock()
        self.ws_id = None
        self.location = ""
        self.bus = None
        self.cmd_consumer = None
        self.monitor_up = False
        self.central_up = False
        self.blocked = False
        self.ko = False                 # avería simulada con la tecla 'k'
        self.session = None             # riego en curso
        self.manual_req = None
        self.outbox = Outbox()
        self.wake = threading.Event()
        self.tag = "WS ENGINE"
        self._last_status = None
        # --- Release 2
        self.key = None                 # clave simétrica de la WS (la entrega WM_Central vía el monitor)
        self.tampered = None            # tecla 'c': clave local alterada para probar el error de cifrado
        self.crypto_error = ""          # "Mensajes con WM_Central no comprensibles"
        self.last_ok = 0.0              # último mensaje de la Central descifrado correctamente
        self.weather_hold = False       # alerta climática: termina el riego y queda fuera de servicio
        self.weather_cmd_ts = 0.0       # última orden de clima recibida por Kafka (manda sobre el PING)

    # ---utilidades
    def say(self, msg, col=None):
        log(self.tag, msg, col)

    def active_key(self):
        return self.tampered or self.key

    def status(self):
        if not self.monitor_up:
            return ("AVERIADA (sin monitor)", "red")
        if self.ko:
            return ("KO · fuga/avería simulada", "red")
        if self.session and self.session.get("paused"):
            s = self.session
            return (f"PARADO por el operario · {s['volume']:.2f} L · {s['ticks']}/{s['duration']} s · op {s['op']}",
                    "yellow")
        if self.session:
            s = self.session
            extra = " · ALERTA CLIMÁTICA: al terminar pasará a fuera de servicio" if self.weather_hold else ""
            return (f"REGANDO · {s['flow']:.1f} L/min · {s['volume']:.2f} L · {s['ticks']}/{s['duration']} s · "
                    f"op {s['op']}{extra}", "green")
        if not self.key and self.central_up:
            return ("FUERA DE SERVICIO (sin clave de cifrado: claves revocadas o pendiente de autenticación)", "orange")
        if self.crypto_error:
            return (f"ERROR DE CIFRADO · {self.crypto_error}", "red")
        if self.blocked:
            return ("OUT OF SERVICE (bloqueada por Central)", "orange")
        if self.weather_hold:
            return ("FUERA DE SERVICIO (alerta climática de WM_W)", "orange")
        if not self.central_up:
            return ("SIN CONEXIÓN con WM_Central: no admite riegos", "red")
        return ("DISPONIBLE", "green")

    def show_status_change(self):
        st = self.status()[0].split(" ·")[0]
        if st != self._last_status:
            self._last_status = st
            text, col = self.status()
            self.say(f"ESTADO → {text}", col)

    def unavailable_reason(self):
        if not self.monitor_up:
            return "WS averiada: sin conexión con su monitor"
        if self.ko:
            return "WS con fuga/avería (KO)"
        if not self.key:
            return "WS sin clave de cifrado (claves revocadas o pendiente de autenticación)"
        if self.crypto_error:
            return "Mensajes con WM_Central no comprensibles"
        if self.blocked:
            return "WS fuera de servicio (Out of Service)"
        if self.weather_hold:
            return "WS fuera de servicio por alerta climática"
        if not self.central_up:
            return "Imposible conectar con WM_Central"
        if self.session:
            return "la WS ya está regando"
        return None

    # --- cifrado
    def send_evt(self, topic, obj, sync=True, timeout=5):
        """Envía a la Central un mensaje CIFRADO con la clave de la WS."""
        key = self.active_key()
        if not key or not self.bus or not self.ws_id:
            return False
        env_msg = seal(self.ws_id, key, dict(obj, ws=self.ws_id))
        if sync:
            return self.bus.send_sync(topic, env_msg, key=self.ws_id, timeout=timeout)
        try:
            self.bus.send(topic, env_msg, key=self.ws_id)
            return True
        except Exception:
            return False

    def set_crypto_error(self, text):
        if text != self.crypto_error:
            self.crypto_error = text
            if text:
                self.say(f"*** {text} ***", "red")
            else:
                self.say("Comunicación cifrada con WM_Central RESTABLECIDA", "green")
            self.show_status_change()
            if not text:
                self.wake.set()

    def set_key(self, key):
        key = None if key in (None, "", "-") else key
        if key == self.key:
            return
        old, self.key = self.key, key
        self.last_ok = time.time()            # margen antes de dar por perdida la comunicación
        self.crypto_error = ""
        if key:
            self.say(f"Clave de cifrado simétrico {'nueva ' if old else ''}recibida del monitor "
                     f"(huella {key_fingerprint(key)})", "cyan")
        else:
            self.say("Clave de cifrado retirada (claves revocadas por WM_Central): FUERA DE SERVICIO", "orange")
            with self.lock:
                if self.session:
                    self.end_session("CENTRAL")
        self.show_status_change()
        self.wake.set()

    # --- Kafka
    def kafka_init(self):
        """Conecta con Kafka y se posiciona al final de wm.ws.commands (reintenta hasta lograrlo)."""
        warned = False
        while True:
            try:
                bus = KafkaBus(self.kafka, "wm-ws-engine")
                bus.ensure_topics()
                self.cmd_consumer = bus.tail_consumer([T_CMD])
                self.bus = bus
                self.say(f"Conectado a Kafka ({self.kafka})", "green")
                return
            except Exception as e:
                if not warned:
                    self.say(f"Imposible conectar con Kafka ({self.kafka}): {e}. Reintentando...", "red")
                    warned = True
                time.sleep(3)

    def cmd_loop(self):
        warned_plain = False
        while True:
            try:
                m, _raw = poll_json(self.cmd_consumer, 1.0)
                if not m or m.get("ws") != self.ws_id:
                    continue
                if "enc" not in m:
                    if not warned_plain:
                        self.say("Orden SIN CIFRAR descartada (las órdenes de la Central deben ir cifradas)", "red")
                        warned_plain = True
                    continue
                try:
                    inner = unseal(self.active_key(), m)
                except CryptoError as e:
                    if self.key:
                        self.set_crypto_error(f"Mensajes con WM_Central no comprensibles ({e})")
                    continue
                self.last_ok = time.time()
                self.set_crypto_error("")
                self.handle_cmd(inner)
            except Exception as e:
                self.say(f"Error leyendo órdenes de Kafka: {e}. Reconectando...", "red")
                try:
                    self.cmd_consumer = self.bus.tail_consumer([T_CMD])
                except Exception:
                    time.sleep(2)

    def heartbeat_loop(self):
        """Latido cifrado a la Central. Si no llega ninguna respuesta descifrable, la comunicación
        cifrada está rota (clave distinta en uno de los extremos)."""
        while True:
            time.sleep(HB_EVERY)
            if not (self.key and self.monitor_up and self.central_up and self.bus):
                continue
            with self.lock:                       # el latido dice qué riego tiene la WS (para detectar fantasmas)
                s = self.session
                hb = {"t": "HB", "req": s["req_id"] if s else None, "paused": bool(s and s.get("paused"))}
            self.send_evt(T_EVT, hb, sync=False)
            if time.time() - self.last_ok > HB_TIMEOUT and not self.crypto_error:
                self.set_crypto_error("Mensajes con WM_Central no comprensibles "
                                      "(sin respuesta válida a los latidos cifrados)")

    def handle_cmd(self, m):
        t = m.get("t")
        if t == "HB_ACK":
            return
        if t == "START":          # (el consumidor 'tail' empieza en el final: no hay órdenes caducadas)
            self.on_start(m)
        elif t == "STOP":
            with self.lock:
                if self.session and m.get("req_id") in (self.session["req_id"], "", None):
                    self.say(f"WM_Central ordena PARAR el riego ({m.get('reason')})", "yellow")
                    self.end_session(m.get("reason") or "CENTRAL")
        elif t in ("PAUSE", "RESUME"):
            self.on_pause(m)
        elif t == "BLOCK":
            with self.lock:
                self.blocked = True
                self.say("WM_Central ha BLOQUEADO la WS → OUT OF SERVICE", "orange")
                if self.session:
                    self.end_session("BLOQUEO")
            self.show_status_change()
        elif t == "ACTIVATE":
            with self.lock:
                self.blocked = False
            self.say("WM_Central ha ACTIVADO la WS", "green")
            self.show_status_change()
        elif t == "WEATHER_ALERT":
            self.weather_cmd_ts = time.time()
            self.set_weather(True, m.get("reason", ""))
        elif t == "WEATHER_OK":
            self.weather_cmd_ts = time.time()
            self.set_weather(False)
        elif t == "DENIED":
            if self.manual_req == m.get("req_id"):
                self.manual_req = None
                self.say(f"WM_Central DENEGÓ el riego manual: {m.get('reason')}", "red")

    def set_weather(self, on, reason=""):
        with self.lock:
            if on == self.weather_hold:
                return
            self.weather_hold = on
            if on:
                self.say(f"WM_Central: PARADA por ALERTA CLIMÁTICA {('(' + reason + ')') if reason else ''}", "orange")
                if self.session:
                    self.say("El riego en curso finalizará con normalidad; después la WS quedará fuera de servicio",
                             "orange")
            else:
                self.say("WM_Central: alerta climática CANCELADA → WS restaurada", "green")
        self.show_status_change()

    def on_start(self, m):
        req_id = m.get("req_id")
        with self.lock:
            why = self.unavailable_reason()
            if why:
                self.say(f"START {req_id} rechazado: {why}", "red")
                self.send_evt(T_EVT, {"t": "START_NACK", "req_id": req_id, "reason": why})
                return
            if not self.send_evt(T_EVT, {"t": "START_ACK", "req_id": req_id}):
                self.say("No se pudo confirmar el inicio a Central (Kafka): no se riega", "red")
                return
            dur = int(m.get("duration", 30))
            self.session = {"req_id": req_id, "op": m.get("op", "?"), "duration": dur,
                            "ticks": 0, "volume": 0.0, "flow": 0.0}
            self.manual_req = None
            self.persist_session()
            self.say(f"Riego AUTORIZADO por Central (req {req_id}, operario {self.session['op']}, {dur} s): "
                     f"ELECTROVÁLVULA ABIERTA", "green")
        self.show_status_change()

    def on_pause(self, m):
        """Parar (cerrar electroválvula sin terminar el riego) o reanudarlo, por orden del operario."""
        pause = m.get("t") == "PAUSE"
        with self.lock:
            s = self.session
            if not s or s["req_id"] != m.get("req_id") or bool(s.get("paused")) == pause:
                return
            s["paused"] = pause
            s["flow"] = 0.0
            self.persist_session()
            self.say(f"El operario ha {'PARADO' if pause else 'REANUDADO'} el riego {s['req_id']}: ELECTROVÁLVULA "
                     f"{'CERRADA' if pause else 'ABIERTA'} ({s['volume']:.2f} L, {s['ticks']}/{s['duration']} s)",
                     "yellow" if pause else "green")
            self.send_evt(T_EVT, {"t": "PAUSED" if pause else "RESUMED", "req_id": s["req_id"],
                                  "volume": round(s["volume"], 3), "elapsed": s["ticks"]})
        self.show_status_change()

    # --- riego
    def session_file(self):
        return os.path.join(self.args.data_dir, f"session_{self.ws_id}.json")

    def persist_session(self):
        tmp = self.session_file() + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.session, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.session_file())

    def end_session(self, reason):
        with self.lock:
            s = self.session
            if not s:
                return
            self.session = None
            try:
                os.remove(self.session_file())
            except FileNotFoundError:
                pass
            ev = {"t": "END", "ws": self.ws_id, "req_id": s["req_id"], "op": s["op"],
                  "volume": round(s["volume"], 3), "duration": s["ticks"], "reason": reason}
            self.outbox.add(ev)           # persistente: se entrega aunque Kafka/Central estén caídos
            self.wake.set()
            self.say(f"RIEGO FINALIZADO ({REASON_TXT.get(reason, reason)}): {s['volume']:.2f} L en {s['ticks']} s. "
                     f"ELECTROVÁLVULA CERRADA", "cyan")
            if self.weather_hold:
                self.say("Alerta climática activa: la WS pasa a FUERA DE SERVICIO", "orange")
        self.show_status_change()

    def tick_loop(self):
        nxt = time.time() + 1
        while True:
            time.sleep(max(0, nxt - time.time()))
            nxt += 1
            with self.lock:
                s = self.session
                if not s or s.get("paused"):      # parado: el tiempo y el volumen no avanzan
                    continue
                s["ticks"] += 1
                s["flow"] = random.uniform(9.0, 13.0)          # caudalímetro simulado (L/min)
                s["volume"] += s["flow"] / 60.0
                self.persist_session()
                msg = {"t": "TELEMETRY", "req_id": s["req_id"], "flow": round(s["flow"], 2),
                       "volume": round(s["volume"], 3), "elapsed": s["ticks"]}
                self.say(f"Regando: {s['flow']:.1f} L/min · {s['volume']:.2f} L · {s['ticks']}/{s['duration']} s", "green")
                self.send_evt(T_EVT, msg, sync=False)
                if s["ticks"] >= s["duration"]:
                    self.end_session("TIEMPO")

    def outbox_loop(self):
        """Entrega los resúmenes finales a Central. Mientras la WS está en KO se retienen
        (simula que el engine averiado no puede informar) y se envían al recuperarse.
        También se retienen si no hay clave o la comunicación cifrada falla (la Central no los entendería)."""
        while True:
            self.wake.wait(1.0)
            self.wake.clear()
            if self.ko or self.bus is None or self.ws_id is None or not self.key or self.crypto_error:
                continue
            for ev in self.outbox.pending():
                if self.send_evt(T_EVT, ev, timeout=5):
                    self.outbox.done(ev)
                    self.say(f"Resumen final del riego {ev.get('op') or ev['req_id']} entregado a Central "
                             f"({ev['volume']:.2f} L)", "cyan")
                else:
                    break

    # --- enlace con el Monitor
    def link_loop(self):
        warned = None
        while True:
            fc = None
            try:
                fc = connect(self.mhost, self.mport, timeout=3)
                last_wait = None
                while True:
                    r = split_msg(fc.request("HELLO", timeout=8))
                    if r[0] == "ID":
                        break
                    if r[0] == "DENIED":
                        self.say(f"El monitor rechaza el engine: {r[1] if len(r) > 1 else ''}", "red")
                        time.sleep(1)
                        os._exit(2)
                    why = r[1] if len(r) > 1 else "esperando autenticación con WM_Central"
                    if why != last_wait:
                        self.say(f"Esperando al monitor: {why}", "yellow")
                        last_wait = why
                    time.sleep(1)
                self.identify(r[1], r[2] if len(r) > 2 else "")
                if split_msg(fc.request("READY", timeout=8))[0] != "OK":
                    raise ProtocolError("el monitor no aceptó READY")
                self.monitor_up = True
                warned = None
                self.say(f"Conectado al monitor ({self.mhost}:{self.mport})", "green")
                self.show_status_change()
                while True:
                    m = split_msg(fc.recv(timeout=6))
                    if m[0] == "PING":
                        self.on_ping(m)
                        fc.send("KO" if self.ko else "OK", timeout=2)
            except (ConnectionClosed, ProtocolError, TimeoutError, OSError) as e:
                was = self.monitor_up
                self.monitor_up = False
                if was:
                    self.say(f"Monitor perdido ({e}): WS AVERIADA, no admite riegos", "red")
                    with self.lock:
                        if self.session:
                            self.end_session("MONITOR")
                    self.show_status_change()
                elif warned != str(e):
                    self.say(f"Esperando al monitor en {self.mhost}:{self.mport}... ({e})", "yellow")
                    warned = str(e)
                time.sleep(2)
            finally:
                if fc:
                    fc.close()

    def on_ping(self, m):
        """PING#central_up#bloqueada#alerta_climática#clave"""
        changed = False
        with self.lock:
            c_up = m[1] == "1"
            if c_up != self.central_up:
                self.central_up, changed = c_up, True
                self.last_ok = time.time()
                self.say("Conexión con WM_Central RESTABLECIDA" if c_up else
                         "Imposible conectar con WM_Central (el riego en curso continúa hasta finalizar)",
                         "green" if c_up else "red")
            if c_up and len(m) > 2 and m[2] in ("0", "1"):
                b = m[2] == "1"
                if b != self.blocked:
                    self.blocked, changed = b, True
                    if b and self.session:
                        self.end_session("BLOQUEO")
        # el monitor también informa de la alerta (por si se perdió la orden de Kafka); si acaba de llegar
        # una orden por Kafka, el dato del monitor puede ir un segundo atrasado y no se tiene en cuenta
        if c_up and len(m) > 3 and m[3] in ("0", "1") and time.time() - self.weather_cmd_ts > 3:
            self.set_weather(m[3] == "1")
        if len(m) > 4 and c_up:
            self.set_key(m[4])
        if changed:
            self.show_status_change()

    def identify(self, ws_id, location):
        if self.ws_id == ws_id:
            return
        self.ws_id, self.location = ws_id, location
        self.tag = f"{ws_id} ENGINE"
        self.say(f"ID asignado por el monitor: {ws_id} · {location}", "cyan")
        self.outbox.open(os.path.join(self.args.data_dir, f"outbox_{ws_id}.jsonl"))
        # ¿Hubo un riego a medias cuando el engine cayó? -> se informa a Central.
        sf = self.session_file()
        if os.path.exists(sf):
            try:
                with open(sf) as f:
                    s = json.load(f)
                self.outbox.add({"t": "END", "ws": ws_id, "req_id": s["req_id"], "op": s["op"],
                                 "volume": round(s["volume"], 3), "duration": s["ticks"],
                                 "reason": "INTERRUMPIDO"})
                os.remove(sf)
                self.say(f"Riego interrumpido recuperado del disco: {s['volume']:.2f} L "
                         f"(se enviará a Central)", "yellow")
            except Exception as e:
                self.say(f"No se pudo recuperar el riego interrumpido: {e}", "red")
        self.wake.set()

    # --- teclado
    def menu(self):
        self.say("Menú:  [r] regar manualmente · [f] finalizar riego · [k] simular KO/recuperar · "
                 "[c] alterar/restaurar clave local (prueba) · [s] estado · [h] ayuda · [q] salir", "cyan")

    def keyboard_loop(self):
        """Menú de la WS: basta PULSAR UNA TECLA (sin Enter). Requiere 'docker run -it';
        sin terminal el engine sigue funcionando, pero sin menú."""
        if not sys.stdin or not sys.stdin.isatty():
            while True:
                time.sleep(3600)
        self.menu()
        while True:
            try:
                c = read_key().lower()
            except Exception:
                return
            if c == "":                # stdin cerrado: el engine sigue funcionando
                while True:
                    time.sleep(3600)
            if c == "r":
                try:
                    d = input("  Duración del riego en segundos [30]: ").strip()
                except EOFError:
                    d = ""
                self.manual_start(int(d) if d.isdigit() else 30)
            elif c == "f":
                if self.session:
                    self.end_session("MANUAL_WS")
                else:
                    self.say("No hay ningún riego en curso", "yellow")
            elif c == "k":
                self.toggle_ko()
            elif c == "c":
                self.toggle_tamper()
            elif c == "s":
                t, col = self.status()
                self.say(f"ESTADO: {t}  (Central: {'ok' if self.central_up else 'caída'}, "
                         f"monitor: {'ok' if self.monitor_up else 'caído'}, "
                         f"clave: {key_fingerprint(self.active_key()) or 'ninguna'}"
                         f"{' ALTERADA' if self.tampered else ''})", col)
            elif c == "q":
                self.say("Engine detenido.")
                os._exit(0)
            elif c.strip():
                self.menu()

    def toggle_tamper(self):
        """Prueba de la guía: cambiar la clave simétrica SOLO en este extremo."""
        if self.tampered:
            self.tampered = None
            self.say(f"*** PRUEBA: clave local RESTAURADA (huella {key_fingerprint(self.key)}) ***", "green")
        elif self.key:
            self.tampered = new_key()
            self.say(f"*** PRUEBA: clave local CAMBIADA solo en el engine (huella "
                     f"{key_fingerprint(self.tampered)}): la Central no entenderá los mensajes ***", "red")
        else:
            self.say("Todavía no hay clave de cifrado", "yellow")
        self.last_ok = time.time()

    def manual_start(self, duration):
        with self.lock:
            why = self.unavailable_reason()
        if why:
            self.say(f"No se puede regar: {why}", "red")
            return
        req_id = new_id("M")
        self.manual_req = req_id
        ok = self.send_evt(T_REQ, {"t": "REQ", "req_id": req_id, "op": f"WS:{self.ws_id}", "src": "WS",
                                   "duration": duration})
        if ok:
            self.say(f"Petición de riego manual ({duration} s) enviada a WM_Central. Esperando autorización...", "cyan")
        else:
            self.manual_req = None
            self.say("Imposible conectar con WM_Central (Kafka no responde)", "red")

    def toggle_ko(self):
        with self.lock:
            self.ko = not self.ko
            if self.ko:
                self.say("*** KO: se simula una FUGA/AVERÍA. Se reportará KO al monitor ***", "red")
                if self.session:
                    self.end_session("FUGA")
            else:
                self.say("*** Avería RESUELTA: se reporta OK al monitor ***", "green")
                self.wake.set()       # entrega los resúmenes retenidos
        self.show_status_change()

def main():
    ap = argparse.ArgumentParser(description="WM_WS_E - Engine de la Watering Station (Release 2)")
    ap.add_argument("--kafka", default=env("KAFKA_BOOTSTRAP"), required=env("KAFKA_BOOTSTRAP") is None,
                    help="host:puerto del broker de Kafka (o variable KAFKA_BOOTSTRAP)")
    ap.add_argument("--monitor", default=env("WM_MONITOR", "localhost:6000"), help="host:puerto del WM_WS_M")
    ap.add_argument("--data-dir", default=env("WM_DATA_DIR", "./data"), help="carpeta del estado persistente")
    args = ap.parse_args()
    print(color("=" * 64, "cyan"))
    print(color("  WM_WS_E · Engine de la Watering Station", "bold"))
    print(color("=" * 64, "cyan"), flush=True)
    e = Engine(args)
    e.kafka_init()
    for t in (e.cmd_loop, e.tick_loop, e.outbox_loop, e.link_loop, e.heartbeat_loop):
        threading.Thread(target=t, daemon=True).start()
    try:
        e.keyboard_loop()
    except KeyboardInterrupt:
        print("\nEngine detenido.")

if __name__ == "__main__":
    main()
