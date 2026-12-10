import argparse
import json
import os
import socket
import ssl
import sys
import threading
import time
from datetime import datetime

from wm_common import (ConnectionClosed, FramedConn, HttpUnavailable, ProtocolError, client_ssl_context, color,
                       connect, env, http_json, key_fingerprint, local_ip, log, parse_hostport, split_msg)


class AuthDenied(Exception):
    def __init__(self, code, reason):
        super().__init__(reason)
        self.code, self.reason = code, reason


def hhmmss(ts):
    return datetime.fromtimestamp(ts).strftime("%H:%M:%S") if ts else "-"


class Monitor:
    def __init__(self, args):
        self.args = args
        self.central_host, self.central_port = parse_hostport(args.central)
        self.ws_id = args.id
        # IP del PC de la WS para la auditoría. Dentro de Docker local_ip() da la IP del contenedor y,
        # además, la Central y el Registry ven la IP del proxy de Railway: por eso la WS la comunica.
        self.ip = args.ip or local_ip()
        self.location = args.location or ""
        self.log_tag = f"{self.ws_id} MONITOR"
        self.lock = threading.Lock()
        self.authenticated = False       # Central ha validado esta WS al menos una vez
        self.wait_reason = "pendiente de autenticación con WM_Central"   # lo que se le dice al engine
        self.central_connected = False
        self.blocked = None              # lo que dice Central (None = desconocido)
        self.weather = False             # alerta climática activa (según Central)
        self.engine_connection = None    # conexión del engine activa
        self.engine_status = "KO"        # OK / KO
        self.engine_msg = "esperando al engine"
        # --- Release 2: seguridad
        self.central_ctx = client_ssl_context(args.central_ca)      # socket seguro con WM_Central
        self.registry_ctx = client_ssl_context(args.registry_ca)    # HTTPS con WM_Registry
        os.makedirs(args.data_dir, exist_ok=True)
        self.creds_file = os.path.join(args.data_dir, f"creds_{self.ws_id}.json")
        self.creds = self.load_creds()   # {"token", "expires", "location"} entregado por WM_Registry
        self.key = None                  # clave simétrica entregada por WM_Central (no se guarda en disco)
        self.revoked = False
        self.reauth = threading.Event()  # opción [3] del menú: autenticarse de nuevo
        self.drop = threading.Event()    # cerrar la conexión con Central (tras una baja)
        # alta [1] y autenticación [3] son procesos INDEPENDIENTES: solo se conecta con Central tras pulsar [3]
        # (o en modo --auto). Una vez autenticada, si Central cae, se reconecta sola con el mismo token.
        self.auth_enabled = threading.Event()
        self.kicked = False              # Central cerró la conexión (claves revocadas / token caducado)
        self.unregistered = False        # baja voluntaria: el modo --auto no vuelve a darla de alta
        if self.creds and not self.location:
            self.location = self.creds.get("location", "")

    def say(self, msg, col=None):
        log(self.log_tag, msg, col)

    # ------------------------------------------------------------------ credenciales (disco)
    def load_creds(self):
        try:
            with open(self.creds_file) as f:
                return json.load(f)
        except (OSError, ValueError):
            return None

    def save_creds(self, creds):
        self.creds = creds
        tmp = self.creds_file + ".tmp"
        with open(tmp, "w") as f:
            json.dump(creds, f)
        os.replace(tmp, self.creds_file)
        try:
            os.chmod(self.creds_file, 0o600)
        except OSError:
            pass

    def clear_creds(self):
        self.creds = None
        try:
            os.remove(self.creds_file)
        except FileNotFoundError:
            pass

    # ------------------------------------------------------------------ WM_Registry (API REST sobre HTTPS)
    def registry(self, method, path, body=None):
        return http_json(method, self.args.registry.rstrip("/") + path, body,
                         headers={"X-API-Key": self.args.registry_key or ""}, timeout=6, ssl_ctx=self.registry_ctx)

    def store_registry_creds(self, d):
        self.save_creds({"token": d["token"], "expires": d.get("token_expires"),
                         "location": d.get("location", self.location)})
        self.location = d.get("location", self.location)

    def do_register(self, location=None):
        """Alta (o actualización) en WM_Registry. Devuelve True si se obtienen las credenciales."""
        loc = (location or self.location or "").strip()
        if not loc:
            self.say("Falta la localización de la WS para darla de alta", "red")
            return False
        try:
            code, d = self.registry("PUT", f"/api/ws/{self.ws_id}", {"location": loc, "ip": self.ip})
        except HttpUnavailable as e:
            self.say(f"WM_Registry no responde ({self.args.registry}): {e}", "red")
            return False
        if code in (200, 201):
            self.store_registry_creds(d)
            self.unregistered = False
            self.say(f"ALTA en WM_Registry correcta por canal seguro HTTPS ({'nueva' if code == 201 else 'actualizada'}"
                     f", {self.location}). Token recibido, caduca a las {hhmmss(d.get('token_expires'))}", "green")
            if not self.args.auto:
                self.say("Use la opción [3] del menú para autenticarse en WM_Central con el token recibido", "cyan")
            if not self.authenticated:
                self.wait_reason = "pendiente de autenticación con WM_Central"
            return True
        self.say(f"WM_Registry rechazó el alta (HTTP {code}): {d.get('error', d)}", "red")
        return False

    def do_unregister(self):
        try:
            code, d = self.registry("DELETE", f"/api/ws/{self.ws_id}")
        except HttpUnavailable as e:
            self.say(f"WM_Registry no responde ({self.args.registry}): {e}", "red")
            return
        if code not in (200, 404):
            self.say(f"WM_Registry rechazó la baja (HTTP {code}): {d.get('error', d)}", "red")
            return
        self.clear_creds()
        self.key = None
        self.unregistered = True
        self.auth_enabled.clear()
        self.wait_reason = "WS dada de baja en WM_Registry"
        self.drop.set()
        self.say("BAJA en WM_Registry realizada. La WS deja de prestar servicio", "orange")

    # ------------------------------------------------------------------ autenticación con Central
    def authenticate(self, conn):
        """AUTH#id#token por el socket seguro. Si es correcta, Central devuelve la clave simétrica.
        El token NO se renueva automáticamente: si ha caducado, la WS empieza desde cero ([1] y [3])."""
        if not self.creds:
            raise AuthDenied("NOT_REGISTERED", "WS no registrada en WM_Registry")
        if (self.creds.get("expires") or 0) < time.time() + 2:
            raise AuthDenied("TOKEN_EXPIRED", "token de WM_Registry caducado")
        r = split_msg(conn.request(f"AUTH#{self.ws_id}#{self.creds['token']}#{self.ip}", timeout=12))
        if r[0] == "OK":
            self.location = r[2] if len(r) > 2 and r[2] else self.location
            self.blocked = len(r) > 3 and r[3] == "1"
            self.weather = len(r) > 4 and r[4] == "1"
            self.key = r[5] if len(r) > 5 and r[5] else None
            self.revoked = False
            self.authenticated = True
            self.wait_reason = None
            self.say(f"Autenticada en WM_Central por socket seguro TLS · ubicación {self.location} · "
                     f"clave de cifrado simétrico recibida (huella {key_fingerprint(self.key)}) · "
                     f"token válido hasta las {hhmmss(self.creds.get('expires'))}", "green")
            return
        code = r[1] if len(r) > 1 else "DENIED"
        reason = r[2] if len(r) > 2 else code
        raise AuthDenied(code, reason)

    def start_from_zero(self, reason):
        """Token caducado o no válido: se borran las credenciales; hay que repetir el alta [1] y la autenticación [3]."""
        self.clear_creds()
        self.key = None
        self.auth_enabled.clear()
        self.wait_reason = f"{reason}: la WS debe registrarse y autenticarse de nuevo"
        self.say(f"*** {reason}: la WS EMPIEZA DESDE CERO. Use la opción [1] para registrarse y la [3] para "
                 f"autenticarse ***", "orange")

    def probe_unregistered(self):
        """Opción [3] sin credenciales: la WS intenta autenticarse igualmente (token vacío) para que
        WM_Central consulte a WM_Registry y devuelva la denegación (queda en la auditoría)."""
        try:
            conn = connect(self.central_host, self.central_port, timeout=5, ssl_ctx=self.central_ctx)
            try:
                r = split_msg(conn.request(f"AUTH#{self.ws_id}##{self.ip}", timeout=12))
                try:
                    conn.send("FIN", timeout=2)
                except (ConnectionClosed, ProtocolError, OSError):
                    pass
            finally:
                conn.close()
        except (ConnectionClosed, ProtocolError, ssl.SSLError, OSError) as e:
            self.say(f"Imposible conectar con WM_Central ({self.central_host}:{self.central_port}): {e}", "red")
            return
        if r[0] == "OK":
            self.say("WM_Central ha aceptado la autenticación", "green")
        else:
            code = r[1] if len(r) > 1 else "DENIED"
            reason = r[2] if len(r) > 2 else code
            self.say(f"WM_Central ha DENEGADO la autenticación ({code}): {reason}. "
                     f"Use la opción [1] del menú para darse de alta", "red")

    # ------------------------------------------------------------------ enlace con Central
    def central_connection_loop(self):
        warned = None
        while True:
            if not self.creds:
                if warned != "nocreds":
                    self.say("WS sin credenciales: date de alta en WM_Registry con la opción [1] del menú", "yellow")
                    warned = "nocreds"
                self.wait_reason = self.wait_reason if self.wait_reason else "WS no registrada en WM_Registry"
                self.central_connected = False
                self.auth_enabled.clear()
                self.reauth.wait(2)
                continue
            if not (self.auth_enabled.is_set() or self.args.auto):
                # registrada pero sin pulsar [3]: la autenticación es un proceso independiente del alta
                if warned != "noauth":
                    self.say("WS registrada en WM_Registry: use la opción [3] del menú para autenticarse "
                             "en WM_Central", "yellow")
                    warned = "noauth"
                self.central_connected = False
                self.auth_enabled.wait(1)
                continue
            if self.revoked and not self.reauth.is_set():
                self.central_connected = False
                self.reauth.wait(1)        # solo se reautentica desde el menú
                continue
            central_conn = None
            self.drop.clear()
            self.kicked = False
            try:
                central_conn = connect(self.central_host, self.central_port, timeout=5, ssl_ctx=self.central_ctx)
                self.reauth.clear()
                self.authenticate(central_conn)
                self.central_connected = True
                warned = None

                # latido cada segundo con el estado de salud
                while not self.drop.is_set():
                    if self.reauth.is_set():
                        self.reauth.clear()
                        self.authenticate(central_conn)
                    with self.lock:
                        status, reason = self.engine_status, self.engine_msg
                    response = split_msg(central_conn.request(f"STATUS#{self.ws_id}#{status}#{reason}",
                                                              timeout=5))
                    if response[0] == "REVOKED":
                        # Central borra la clave y CIERRA la conexión: hay que autenticarse de nuevo con [3]
                        self.revoked, self.key = True, None
                        self.kicked, self.central_connected = True, False
                        self.say("*** WM_Central ha REVOCADO las claves de esta WS y ha cerrado la conexión: queda "
                                 "FUERA DE SERVICIO. Use la opción [3] del menú para autenticarse de nuevo ***",
                                 "orange")
                        break
                    if response[0] == "EXPIRED":
                        # el token ha caducado: Central borra la clave y CIERRA la conexión
                        self.kicked, self.central_connected = True, False
                        if (self.creds or {}).get("expires", 0) > time.time() + 2:
                            # ya se pidió un token nuevo con [1]: basta con autenticarse otra vez con [3]
                            self.key = None
                            self.auth_enabled.clear()
                            self.wait_reason = "token caducado: pendiente de autenticación con WM_Central"
                            self.say("*** Token caducado: WM_Central ha cerrado la conexión. Ya hay un token nuevo "
                                     "de WM_Registry: use la opción [3] para autenticarse ***", "orange")
                        else:
                            self.start_from_zero("Token de WM_Registry caducado")
                        break
                    if response[0] == "ACK" and len(response) > 1:
                        is_blocked = response[1] == "1"
                        if is_blocked != self.blocked:
                            self.say("WM_Central: WS BLOQUEADA (Out of Service)" if is_blocked else
                                     "WM_Central: WS ACTIVADA", "orange" if is_blocked else "green")
                        self.blocked = is_blocked
                        weather = len(response) > 2 and response[2] == "1"
                        if weather != self.weather:
                            self.say("WM_Central: ALERTA CLIMÁTICA → parada (fuera de servicio)" if weather else
                                     "WM_Central: alerta climática cancelada → WS restaurada",
                                     "orange" if weather else "green")
                        self.weather = weather
                    time.sleep(1)
                if not self.kicked:          # si la ha cerrado Central no hace falta despedirse
                    try:
                        central_conn.send("FIN", timeout=2)
                    except (ConnectionClosed, ProtocolError, OSError):
                        pass
            except AuthDenied as e:
                self.central_connected = False
                self.wait_reason = e.reason
                if e.code in ("TOKEN_EXPIRED", "TOKEN_INVALID"):
                    self.start_from_zero("Token caducado" if e.code == "TOKEN_EXPIRED" else
                                         f"Token no válido ({e.reason})")
                elif e.code == "NOT_REGISTERED":
                    self.clear_creds()
                    self.say(f"WM_Central ha DENEGADO la autenticación: {e.reason}. "
                             f"Use la opción [1] del menú para darse de alta", "red")
                elif warned != e.code:
                    self.say(f"Autenticación DENEGADA ({e.code}): {e.reason}. Reintentando...", "red")
                    warned = e.code
                time.sleep(3)
            except (ConnectionClosed, ProtocolError, ssl.SSLError, OSError) as e:
                if self.central_connected or warned != "central":
                    self.say(f"Imposible conectar con WM_Central ({self.central_host}:{self.central_port}): "
                             f"{e}. Reintentando...", "red")
                    warned = "central"
                self.central_connected = False
                time.sleep(2)
            finally:
                if central_conn:
                    central_conn.close()

    # ------------------------------------------------------------------ servidor para el Engine
    def engine_socket_server(self):
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("0.0.0.0", self.args.port))
        server.listen(5)
        self.say(f"Esperando al engine en el puerto {self.args.port}", "cyan")
        while True:
            connection, address = server.accept()
            threading.Thread(target=self.attend_engine, args=(connection, address), daemon=True).start()

    def attend_engine(self, connection, address):
        engine_conn = FramedConn(connection, address)
        is_active_engine = False
        try:
            # 1) saludo: el engine pide su identidad (cuando Central ya ha validado la WS)
            while True:
                message = split_msg(engine_conn.recv(timeout=15))
                if message[0] == "HELLO":
                    with self.lock:
                        busy = self.engine_connection is not None
                    if busy:
                        engine_conn.send("DENIED#ya hay un engine conectado a este monitor")
                        return
                    if not self.authenticated:
                        engine_conn.send(f"WAIT#{self.wait_reason or 'pendiente de autenticación'}")
                        continue
                    engine_conn.send(f"ID#{self.ws_id}#{self.location}")
                elif message[0] == "READY":
                    with self.lock:
                        self.engine_connection, is_active_engine = engine_conn, True
                    engine_conn.send("OK")
                    break
            self.say(f"Engine conectado desde {address[0]}:{address[1]}", "green")
            self.set_engine_status("OK")

            # 2) comprobación de salud cada segundo (lleva también la clave simétrica vigente al engine)
            while True:
                blocked_flag = "-" if self.blocked is None else ("1" if self.blocked else "0")
                central_flag = 1 if (self.central_connected or self.kicked) else 0
                response = engine_conn.request(f"PING#{central_flag}#{blocked_flag}#"
                                               f"{1 if self.weather else 0}#{self.key or '-'}", timeout=3)
                if response == "KO":
                    self.set_engine_status("KO", "el engine reporta KO (fuga/avería)")
                else:
                    self.set_engine_status("OK")
                time.sleep(1)
        except (ConnectionClosed, ProtocolError, OSError) as e:
            if is_active_engine:
                self.set_engine_status("KO", f"el engine no responde ({e.__class__.__name__})")
        finally:
            engine_conn.close()
            if is_active_engine:
                with self.lock:
                    self.engine_connection = None

    def set_engine_status(self, status, reason=""):
        with self.lock:
            changed = (status, reason) != (self.engine_status, self.engine_msg)
            self.engine_status, self.engine_msg = status, reason
        if changed:
            if status == "OK":
                self.say("Engine OK → WS operativa", "green")
            else:
                self.say(f"*** AVERÍA: {reason}. Se notifica la FUGA a WM_Central ***", "red")

    # ------------------------------------------------------------------ menú (Release 2)
    def show_status(self):
        c = self.creds or {}
        print(color(f"  WS {self.ws_id} · ubicación: {self.location or '-'}", "bold"))
        print(f"  WM_Registry : {'registrada' if c else 'NO registrada'}"
              + (f" · token caduca {hhmmss(c.get('expires'))}" if c else ""))
        if c and not self.central_connected and not (self.auth_enabled.is_set() or self.args.auto):
            print("  Autenticación: pendiente (opción [3])")
        print(f"  WM_Central  : {'conectada' if self.central_connected else 'sin conexión'}"
              f" · {'CLAVES REVOCADAS' if self.revoked else ('clave ' + key_fingerprint(self.key) if self.key else 'sin clave')}")
        print(f"  Situación   : bloqueada={self.blocked} · alerta climática={self.weather} · "
              f"engine={self.engine_status} {self.engine_msg}")

    def auto_register(self):
        """Modo sin menú (--auto): se da de alta en WM_Registry en cuanto responda (y de nuevo si caduca el token)."""
        while True:
            if not self.creds and not self.unregistered:
                self.do_register()
            time.sleep(5)

    def menu_loop(self):
        if not sys.stdin or not sys.stdin.isatty():
            while True:
                time.sleep(3600)
        while True:
            print(color("\n  [1] Alta en WM_Registry  [2] Baja en WM_Registry  [3] Autenticarse en WM_Central"
                        "  [4] Estado  [0] Salir", "cyan"), flush=True)
            try:
                op = input("  Opción: ").strip()
            except EOFError:
                return
            if op == "1":
                loc = input(f"  Localización [{self.location or ''}]: ").strip() or self.location
                self.do_register(loc)
            elif op == "2":
                if input("  ¿Seguro que quieres dar de baja la WS? (s/N): ").strip().lower() == "s":
                    self.do_unregister()
            elif op == "3":
                if not self.creds:
                    self.say("WS sin credenciales de WM_Registry: se intenta la autenticación igualmente...",
                             "yellow")
                    self.probe_unregistered()
                else:
                    self.say("Solicitando autenticación a WM_Central...", "cyan")
                    self.auth_enabled.set()
                    self.reauth.set()
            elif op == "4":
                self.show_status()
            elif op == "0":
                return


def main():
    parser = argparse.ArgumentParser(description="WM_WS_M - Monitor de la Watering Station (Release 2)")
    parser.add_argument("--port", type=int, default=int(env("WM_MONITOR_PORT", 6000)),
                        help="puerto para el engine")
    parser.add_argument("--central", default=env("WM_CENTRAL"), required=env("WM_CENTRAL") is None,
                        help="host:puerto de WM_Central (o variable WM_CENTRAL)")
    parser.add_argument("--registry", default=env("REGISTRY_URL"), required=env("REGISTRY_URL") is None,
                        help="URL de WM_Registry, p. ej. https://host:8443 (o variable REGISTRY_URL)")
    parser.add_argument("--registry-key", default=env("REGISTRY_API_KEY"), help="API key de WM_Registry")
    parser.add_argument("--registry-ca", default=env("REGISTRY_CA"), help="certificado de WM_Registry (verificación)")
    parser.add_argument("--central-ca", default=env("CENTRAL_CA"), help="certificado de WM_Central (verificación)")
    parser.add_argument("--id", default=env("WS_ID"), required=env("WS_ID") is None, help="ID de la WS")
    parser.add_argument("--location", default=env("WS_LOCATION"), help="ubicación para el alta en WM_Registry")
    parser.add_argument("--ip", default=env("WS_IP"),
                        help="IP del PC de la WS para la auditoría (por defecto, la local)")
    parser.add_argument("--data-dir", default=env("WM_DATA_DIR", "./data"), help="carpeta de las credenciales")
    parser.add_argument("--auto", action="store_true", default=env("WS_AUTO", "0") == "1",
                        help="darse de alta y autenticarse automáticamente (sin usar el menú)")
    args = parser.parse_args()

    print(color("=" * 64, "cyan"))
    print(color(f"  WM_WS_M · Monitor de la WS {args.id}", "bold"))
    print(color("=" * 64, "cyan"), flush=True)

    monitor = Monitor(args)
    threading.Thread(target=monitor.engine_socket_server, daemon=True).start()
    threading.Thread(target=monitor.central_connection_loop, daemon=True).start()
    if args.auto:
        threading.Thread(target=monitor.auto_register, daemon=True).start()
    try:
        monitor.menu_loop()
        if sys.stdin and sys.stdin.isatty():
            os._exit(0)
    except KeyboardInterrupt:
        print("\nMonitor detenido.")


if __name__ == "__main__":
    main()
