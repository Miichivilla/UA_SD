import argparse
import sys
import threading
import time

try:
    import readline                          # permite saber qué lleva escrito el operario en la pregunta
    import ctypes
    # rl_end = nº de bytes escritos en la línea actual. Hace falta porque get_line_buffer()
    # devuelve la respuesta ANTERIOR hasta que se pulsa la primera tecla de la nueva.
    _RL_END = ctypes.c_int.in_dll(ctypes.CDLL(getattr(readline, "__file__", None)), "rl_end")
except Exception:                            # sin readline (Windows sin Docker): se repinta solo la pregunta
    _RL_END = None


def typed_text():
    """Lo que el operario lleva escrito en la pregunta actual ('' si no se puede saber)."""
    if _RL_END is None:
        return ""
    return readline.get_line_buffer().encode("utf-8")[:_RL_END.value].decode("utf-8", "ignore")

from wm_common import (T_FO, T_REQ, T_STATUS, Consumer, TopicPartition, color, connect_kafka, env, local_ip,
                       log, new_id, poll_json)

CENTRAL_TIMEOUT = 3.5      # s sin latido de Central -> "Imposible conectar con WM_Central"
AUTH_TIMEOUT = 15          # s máximo esperando la autorización/denegación


def owned_consumer(bus, topics, group):
    """Consumidor ASIGNADO directamente a las particiones de 'topics' (assign en vez de subscribe).
    Con subscribe(), si el proceso anterior se cerró de golpe (Ctrl+C, docker stop), Kafka espera
    ~45 s (session.timeout.ms) a darlo por muerto antes de repartir la partición: durante ese
    tiempo NO llega ningún mensaje. Con assign() se recibe al instante; el group.id solo sirve
    para guardar por dónde va (si el proceso estuvo parado, al volver recibe lo que se perdió)."""
    c = Consumer({"bootstrap.servers": bus.bootstrap, "group.id": group,
                  "enable.auto.commit": True, "auto.offset.reset": "earliest"})
    md = c.list_topics(timeout=10)
    c.assign([TopicPartition(t, p) for t in topics for p in md.topics[t].partitions])
    return c

class FO:
    def __init__(self, args):
        self.args = args
        self.op = args.id
        self.tag = f"FO {self.op}"
        self.bus = None
        self.status = []            # última lista de WS publicada por Central
        self.last_status = 0.0
        self.waiters = {}
        self.lock = threading.Lock()
        self.central_was_up = None
        self.choosing = False       # True mientras el operario elige un riego en el menú
        self.prompt = None          # pregunta del menú que está esperando respuesta (o None)
        self.out = threading.Lock() # para que los mensajes de los hilos no se mezclen con el menú
        self.ip = args.ip or local_ip()   # Release 2: la Central la anota en el registro de auditoría

    def say(self, msg, col=None):
        """Si el menú está esperando que escribas, el mensaje se imprime ENCIMA de la pregunta
        y la pregunta se vuelve a pintar debajo con lo que llevabas escrito."""
        with self.out:
            p = self.prompt
            if p is not None:
                sys.stdout.write("\r\033[K")          # borra la línea de la pregunta
            log(self.tag, msg, col)
            if p is not None:
                sys.stdout.write(p + typed_text())
                sys.stdout.flush()

    def ask(self, prompt):
        """input() que deja la respuesta al lado de la pregunta aunque lleguen mensajes."""
        with self.out:
            self.prompt = prompt
        try:
            return input(prompt)
        finally:
            with self.out:
                self.prompt = None

    def show(self, text):
        with self.out:
            print(text, flush=True)

    def central_up(self):
        return time.time() - self.last_status < CENTRAL_TIMEOUT

    # --------- hilos Kafka
    def status_loop(self):
        c = self.bus.tail_consumer([T_STATUS])
        while True:
            m, _ = poll_json(c, 1.0)
            if m and m.get("t") == "STATUS":
                self.status = m.get("ws", [])
                self.last_status = time.time()
            up = self.central_up()
            if up != self.central_was_up:
                if up:
                    self.say("Conectado con WM_Central", "green")
                elif self.central_was_up is not None:
                    self.say("Imposible conectar con WM_Central", "red")
                self.central_was_up = up

    def notify_loop(self):
        # Grupo propio del operario: si la app se cierra, al volver recibe lo que se perdió
        c = owned_consumer(self.bus, [T_FO], f"wm-fo-{self.op}")
        while True:
            m, _ = poll_json(c, 1.0)
            if not m or m.get("op") != self.op:
                continue                       # solo mensajes de MIS riegos
            self.on_notify(m)

    def on_notify(self, m):
        t, req = m.get("t"), m.get("req_id")
        with self.lock:
            w = self.waiters.get(req)
        prefix = "" if w else "(servicio anterior) "    # solo se marca lo que llega de riegos de antes
        if t == "INFO":
            self.say(f"{prefix}{m['msg']}", "cyan")
        elif t == "AUTHORIZED":
            self.say(f"{prefix}{m['msg']}", "green")
            if w:
                w["authorized"] = True
        elif t == "TELEMETRY":
            if not w or self.choosing:
                return                         # servicio anterior, o el operario está eligiendo en el menú
            self.say(f"{prefix}Regando: {m['flow']:.1f} L/min · {m['volume']:.2f} L · "
                     f"{m['elapsed']}/{m['duration']} s", "green")
        elif t == "INCIDENT":
            self.say(f"{prefix}{m['msg']}", "red")
        elif t == "PAUSED":                    # aviso: riego parado (electroválvula cerrada)
            self.say(f"{prefix}*** AVISO: {m['msg']} ***", "yellow")
            if w:
                w["paused"] = True
        elif t == "RESUMED":                   # aviso: riego de nuevo en marcha
            self.say(f"{prefix}*** AVISO: {m['msg']} ***", "green")
            if w:
                w["paused"] = False
        elif t == "CTRL_ERR":                  # Central no pudo parar/reanudar/finalizar el riego
            self.say(f"{prefix}{m['msg']}", "red")
        elif t in ("DENIED", "END"):
            self.say(f"{prefix}{m['msg']}", "red" if t == "DENIED" else "cyan")
            if w:
                w["result"] = t
                w["event"].set()

    # -- peticiones
    def request(self, ws, duration):
        """Envía una petición y espera a que concluya. Devuelve 'END', 'DENIED' o 'ERROR'."""
        if not self.central_up():
            self.say(f"No se puede pedir riego en {ws}: Imposible conectar con WM_Central", "red")
            return "ERROR"
        req = new_id("F")
        w = {"event": threading.Event(), "result": None, "authorized": False, "paused": False,
             "ws": ws, "duration": int(duration)}
        with self.lock:
            self.waiters[req] = w
        ok = self.bus.send_sync(T_REQ, {"t": "REQ", "req_id": req, "op": self.op, "ws": ws,
                                        "src": "FO", "duration": int(duration), "ip": self.ip}, key=ws)
        if not ok:
            self.say("Imposible enviar la petición (Kafka no responde)", "red")
            return "ERROR"
        self.say(f"Petición {req} enviada: riego de {duration} s en {ws}. Esperando a WM_Central...", "yellow")
        t0, warned = time.time(), False
        limit = AUTH_TIMEOUT
        while not w["event"].wait(1):
            if w["authorized"]:
                limit = int(duration) + 120      # ya está regando: esperamos al resumen final
            if w["paused"]:
                t0 = time.time()                 # mientras está parado no corre el tiempo de espera
            if not self.central_up() and not warned:
                self.say("Imposible conectar con WM_Central. La WS terminará el riego; "
                         "el resumen llegará cuando Central vuelva.", "red")
                warned = True
            if time.time() - t0 > limit:
                self.say(f"Sin respuesta de WM_Central para {req}. Se pasa a la siguiente.", "red")
                self.forget(req)
                return "ERROR"
        self.forget(req)
        return w["result"]

    def forget(self, req):
        with self.lock:
            self.waiters.pop(req, None)

    def request_async(self, ws, duration):
        """Lanza la petición en segundo plano: el menú queda libre para pedir más riegos
        (en otras WS) mientras este está en marcha."""
        threading.Thread(target=self.request, args=(ws, duration), daemon=True).start()

    # -- control de riegos en curso (parar / reanudar / finalizar)
    def active(self):
        """Mis riegos autorizados que aún no han terminado."""
        with self.lock:
            return [(r, w) for r, w in self.waiters.items() if w["authorized"] and not w["event"].is_set()]

    def pick_active(self, want_paused=None):
        rows = [(r, w) for r, w in self.active() if want_paused is None or w["paused"] == want_paused]
        if not rows:
            self.say("No tienes ningún riego " + ("parado" if want_paused else "en marcha" if want_paused is False
                                                   else "en curso"), "yellow")
            return None
        if len(rows) == 1:                     # un solo riego: se usa directamente, sin preguntar
            return rows[0]
        self.choosing = True                   # la telemetría no se imprime mientras se elige (taparía la pregunta)
        try:
            for i, (r, w) in enumerate(rows, 1):
                print(f"  [{i}] {w['ws']:<10}{r:<14}{w['duration']} s  {'(PARADO)' if w['paused'] else '(regando)'}")
            sel = self.ask("  Riego [1]: ").strip() or "1"
        finally:
            self.choosing = False
        if not sel.isdigit() or not 1 <= int(sel) <= len(rows):
            self.say("Selección no válida", "red")
            return None
        return rows[int(sel) - 1]

    def control(self, action, want_paused=None):
        """Envía a Central PAUSE / RESUME / STOP para uno de mis riegos. El aviso llega
        después por wm.fo.notify, cuando la WS lo ha confirmado."""
        if not self.central_up():
            self.say("Imposible conectar con WM_Central", "red")
            return
        sel = self.pick_active(want_paused)
        if not sel:
            return
        req, w = sel
        ok = self.bus.send_sync(T_REQ, {"t": action, "req_id": req, "op": self.op, "ws": w["ws"], "src": "FO",
                                        "ip": self.ip},
                                key=w["ws"])
        txt = {"PAUSE": "parar", "RESUME": "reanudar", "STOP": "finalizar"}[action]
        if ok:
            self.say(f"Orden de {txt} el riego {req} en {w['ws']} enviada a WM_Central...", "yellow")
        else:
            self.say("Imposible enviar la orden (Kafka no responde)", "red")

    def run_file(self, path):
        try:
            with open(path, encoding="utf-8") as f:
                lines = [l.strip() for l in f if l.strip() and not l.strip().startswith("#")]
        except FileNotFoundError:
            self.say(f"El fichero {path} no existe", "red")
            return
        self.say(f"Procesando {len(lines)} peticiones del fichero {path}", "cyan")
        while not self.central_up():            # espera inicial a que Central esté viva
            time.sleep(1)
        for i, line in enumerate(lines, 1):
            parts = [p.strip() for p in line.split(",")]
            ws, dur = parts[0], (parts[1] if len(parts) > 1 and parts[1].isdigit() else "10")
            self.say(f"--- Petición {i}/{len(lines)}: {ws}, {dur} s ---", "bold")
            self.request(ws, dur)
            if i < len(lines):
                self.say("Esperando 4 segundos...", "gray")
                time.sleep(4)
        self.say("Fichero completado", "green")

    def show_ws(self):
        if not self.central_up():
            self.say("Imposible conectar con WM_Central", "red")
            return
        cols = {"AVAILABLE": "green", "WATERING": "green", "LEAK": "red",
                "OUT_OF_SERVICE": "orange", "DISCONNECTED": "gray"}
        print(color(f"  {'ID':<12}{'UBICACIÓN':<20}ESTADO", "bold"))
        for w in self.status:
            print(color(f"  {w['id']:<12}{w['location'][:19]:<20}{w['label']}", cols.get(w["state"])))
        avail = [w["id"] for w in self.status if w["state"] == "AVAILABLE"]
        print(f"  Disponibles: {', '.join(avail) or 'ninguna'}")

    def menu_loop(self):
        if not sys.stdin or not sys.stdin.isatty():
            while True:                       # sin terminal: solo modo fichero
                time.sleep(3600)
        while True:
            self.show(color("\n  [1] Solicitar riego  [2] Ver WS  [3] Procesar fichero  [4] Parar riego  "
                            "[5] Reanudar riego  [6] Finalizar riego  [0] Salir", "cyan"))
            try:
                op = self.ask("  Opción: ").strip()
            except EOFError:
                return
            if op == "1":
                ws = self.ask("  ID de la WS: ").strip()
                d = self.ask("  Duración en segundos [10]: ").strip()
                if ws:
                    self.request_async(ws, d if d.isdigit() else "10")
            elif op == "2":
                self.show_ws()
            elif op == "3":
                p = self.ask(f"  Fichero [{self.args.file or 'solicitudes.txt'}]: ").strip()
                threading.Thread(target=self.run_file, args=(p or self.args.file or "solicitudes.txt",),
                                 daemon=True).start()
            elif op == "4":
                self.control("PAUSE", want_paused=False)
            elif op == "5":
                self.control("RESUME", want_paused=True)
            elif op == "6":
                self.control("STOP")
            elif op == "0":
                return

def main():
    ap = argparse.ArgumentParser(description="WM_FO - Aplicación del operario")
    ap.add_argument("--kafka", default=env("KAFKA_BOOTSTRAP"), required=env("KAFKA_BOOTSTRAP") is None,
                    help="host:puerto del broker Kafka (o variable KAFKA_BOOTSTRAP)")
    ap.add_argument("--id", default=env("FO_ID"), required=env("FO_ID") is None, help="ID del operario")
    ap.add_argument("--file", default=env("FO_FILE"), help="fichero de peticiones a procesar al arrancar")
    ap.add_argument("--ip", default=env("FO_IP"), help="IP del operario para la auditoría (por defecto, la local)")
    args = ap.parse_args()
    print(color("=" * 64, "cyan"))
    print(color(f"  WM_FO · Operario {args.id}", "bold"))
    print(color("=" * 64, "cyan"), flush=True)
    fo = FO(args)
    fo.bus = connect_kafka(args.kafka, f"wm-fo-{args.id}", fo.say)
    threading.Thread(target=fo.status_loop, daemon=True).start()
    threading.Thread(target=fo.notify_loop, daemon=True).start()
    try:
        if args.file:                         # el fichero se procesa en segundo plano: el menú sigue libre
            threading.Thread(target=fo.run_file, args=(args.file,), daemon=True).start()
        fo.menu_loop()
    except KeyboardInterrupt:
        pass
    print("\nWM_FO detenido.")

if __name__ == "__main__":
    main()