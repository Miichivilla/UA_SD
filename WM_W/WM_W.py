"""WM_W - Weather Control Office.
Cada 4 segundos consulta en OpenWeather (Current weather data) el clima de la ciudad de cada WS y
lo notifica a WM_Central a través de API_Central:
  - temperatura < 0 ºC o lluvia  -> alerta  (la Central para la WS)
  - clima favorable             -> cancelación de la alerta (la WS se restaura)
"""
import argparse
import json
import os
import sys
import threading
import time
import urllib.parse

from wm_common import HttpUnavailable, color, env, http_json, local_ip, log

RAIN = ("Rain", "Drizzle", "Thunderstorm")


def say(msg, col=None):
    log("WM_W", msg, col)


class WeatherOffice:
    def __init__(self, args):
        self.args = args
        self.lock = threading.Lock()
        self.cfg = {"openweather_api_key": args.api_key or "", "api_central": args.api_central.rstrip("/")}
        self.cfg_mtime = None
        self.cities = {}                # ws -> ciudad (manual: fichero / menú)
        self.cities_mtime = None
        self.auto = {}                  # ws -> localización registrada (API_Central)
        self.last = {}                  # ws -> último resultado
        self.sent = set()               # WS de las que se ha informado a la Central
        self.ip = args.ip or local_ip()
        self.api_ok = None
        self.svc = (None, "")
        # OpenWeather consume llamadas de la cuenta: las consultas se pueden PAUSAR desde el menú [6]
        self.paused = threading.Event()
        if args.paused:
            self.paused.set()
        self.load_config()
        self.load_cities()

    # ------------------------------------------------------------------ ficheros
    def load_config(self):
        try:
            mt = os.path.getmtime(self.args.config)
        except OSError:
            return
        if mt == self.cfg_mtime:
            return
        try:
            with open(self.args.config, encoding="utf-8") as f:
                data = json.load(f)
            with self.lock:
                for k in ("openweather_api_key", "api_central"):
                    if data.get(k):
                        self.cfg[k] = str(data[k]).strip().rstrip("/")
            if self.cfg_mtime is not None:
                say(f"Configuración recargada de {self.args.config}", "cyan")
            self.cfg_mtime = mt
        except (OSError, ValueError) as e:
            say(f"No se pudo leer {self.args.config}: {e}", "red")

    def save_config(self):
        with open(self.args.config, "w", encoding="utf-8") as f:
            json.dump(self.cfg, f, indent=2)
        self.cfg_mtime = os.path.getmtime(self.args.config)

    def load_cities(self):
        try:
            mt = os.path.getmtime(self.args.cities)
        except OSError:
            return
        if mt == self.cities_mtime:
            return
        new = {}
        with open(self.args.cities, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                sep = "=" if "=" in line else ","
                ws, _, city = line.partition(sep)
                if ws.strip() and city.strip():
                    new[ws.strip()] = city.strip()
        with self.lock:
            changed = new != self.cities
            self.cities = new
        if changed and self.cities_mtime is not None:
            say(f"Ciudades recargadas de {self.args.cities}: {self.describe(new)}", "cyan")
        self.cities_mtime = mt

    def save_cities(self):
        with self.lock:
            items = sorted(self.cities.items())
        with open(self.args.cities, "w", encoding="utf-8") as f:
            f.write("# WS=Ciudad  (se relee automáticamente; SIM:<temp>[:lluvia] para simular)\n")
            for ws, city in items:
                f.write(f"{ws}={city}\n")
        self.cities_mtime = os.path.getmtime(self.args.cities)

    @staticmethod
    def describe(d):
        return ", ".join(f"{k}={v}" for k, v in sorted(d.items())) or "(ninguna)"

    # ------------------------------------------------------------------ API_Central
    def api(self, method, path, body=None):
        try:
            code, d = http_json(method, self.cfg["api_central"] + path, body, timeout=3)
        except HttpUnavailable as e:
            self.set_api(False, str(e))
            return None, None
        self.set_api(code < 500 or code == 503, f"HTTP {code}")
        if code == 503:
            self.set_api_msg(d.get("error", ""))
        return code, d

    def set_api(self, ok, msg=""):
        if ok != self.api_ok:
            if ok:
                say(f"Conectado con API_Central ({self.cfg['api_central']})", "green")
            else:
                say(f"Imposible conectar con API_Central ({self.cfg['api_central']}): {msg}", "red")
            self.api_ok = ok

    _last_api_msg = ""

    def set_api_msg(self, msg):
        if msg != self._last_api_msg:
            self._last_api_msg = msg
            say(f"API_Central: {msg} (las alertas se reenviarán en el próximo ciclo)", "yellow")

    def sync_registered(self):
        code, d = self.api("GET", "/api/ws")
        if code == 200 and isinstance(d, list):
            self.auto = {w["id"]: w.get("location", "") for w in d if w.get("location")}

    # ------------------------------------------------------------------ OpenWeather
    def query(self, city):
        """Devuelve dict(temp, desc, alert, reason) o lanza HttpUnavailable / ValueError."""
        if city.upper().startswith("SIM:"):
            parts = city.split(":")
            temp = float(parts[1])
            rain = len(parts) > 2 and parts[2].lower().startswith("lluv")
            return self.evaluate(temp, "lluvia (simulada)" if rain else "simulado", rain)
        key = self.cfg["openweather_api_key"]
        if not key:
            raise PermissionError("falta el API key de OpenWeather (opción 4 del menú o wm_w_config.json)")
        url = (f"{self.args.openweather}?q={urllib.parse.quote(city)}&appid={urllib.parse.quote(key)}"
               f"&units=metric&lang=es")
        code, d = http_json("GET", url, timeout=3)
        if code == 401:
            raise PermissionError("API key de OpenWeather incorrecta")
        if code == 404:
            raise ValueError(f"ciudad '{city}' no encontrada en OpenWeather")
        if code != 200:
            raise HttpUnavailable(f"OpenWeather respondió HTTP {code}")
        temp = float(d["main"]["temp"])
        w = (d.get("weather") or [{}])[0]
        rain = w.get("main") in RAIN or "rain" in d
        return self.evaluate(temp, w.get("description", ""), rain)

    @staticmethod
    def evaluate(temp, desc, rain):
        reasons = []
        if temp < 0:
            reasons.append(f"temperatura bajo 0 ºC ({temp:.1f} ºC)")
        if rain:
            reasons.append("lluvia")
        return {"temp": round(temp, 1), "desc": desc, "alert": bool(reasons), "reason": " y ".join(reasons)}

    def cycle(self):
        self.load_config()
        self.load_cities()
        self.sync_registered()
        with self.lock:
            targets = dict(self.auto)
            targets.update(self.cities)              # lo indicado a mano tiene prioridad
        svc_ok, svc_msg = True, ""
        paused = self.paused.is_set()
        cache = {}                                   # una sola consulta por ciudad en cada ciclo
        for ws, city in sorted(targets.items()):
            if paused and not city.upper().startswith("SIM:"):
                continue                             # en pausa solo se evalúan las ciudades simuladas (gratis)
            info = {"city": city, "temp": None, "desc": "", "alert": None, "reason": "", "error": ""}
            ck = city.strip().lower()
            res = cache.get(ck)
            if res is None:
                try:
                    res = self.query(city)
                except HttpUnavailable as e:
                    svc_ok, svc_msg = False, f"Imposible acceder al clima. Conexión con OpenWeather no disponible ({e})"
                    break
                except PermissionError as e:
                    svc_ok, svc_msg = False, str(e)
                    break
                except (ValueError, KeyError, TypeError) as e:
                    res = {"error": str(e)}
                cache[ck] = res
            info.update(res)
            self.report(ws, info)
        if paused and svc_ok:
            svc_msg = "Consultas a OpenWeather EN PAUSA (se mantienen las últimas alertas)"
        if (svc_ok, svc_msg) != self.svc:
            if paused and svc_ok:
                say(svc_msg, "yellow")
            else:
                say("Conexión con OpenWeather disponible" if svc_ok else svc_msg, "green" if svc_ok else "red")
            self.svc = (svc_ok, svc_msg)
        self.api("PUT", "/api/weather", {"ok": svc_ok, "msg": svc_msg})
        for ws in list(self.sent - set(targets)):    # WS que ya no tienen localización: se cancela su alerta
            if self.api("DELETE", f"/api/weather/{ws}")[0] in (200, 202):
                self.sent.discard(ws)
                self.last.pop(ws, None)
                say(f"{ws} sin localización: se cancela su seguimiento", "gray")

    def report(self, ws, info):
        prev = self.last.get(ws, {})
        if info["error"] and info["error"] != prev.get("error"):
            say(f"{ws} ({info['city']}): {info['error']}", "red")
        elif info["alert"] is not None and (info["alert"] != prev.get("alert") or info["city"] != prev.get("city")):
            if info["alert"]:
                say(f"ALERTA en {ws} ({info['city']}: {info['temp']} ºC, {info['desc']}): {info['reason']} "
                    f"→ se notifica a WM_Central", "red")
            elif prev.get("alert"):
                say(f"Clima favorable en {ws} ({info['city']}: {info['temp']} ºC, {info['desc']}) "
                    f"→ se cancela la alerta", "green")
            else:
                say(f"{ws} ({info['city']}): {info['temp']} ºC, {info['desc']} → clima adecuado", "gray")
        self.last[ws] = info
        code, _ = self.api("PUT", f"/api/weather/{ws}", info)
        if code in (200, 202):
            self.sent.add(ws)

    def loop(self):
        while True:
            t0 = time.time()
            try:
                self.cycle()
            except Exception as e:
                say(f"Error en el ciclo de consulta: {e}", "red")
            time.sleep(max(0.5, self.args.interval - (time.time() - t0)))

    # ------------------------------------------------------------------ menú
    def show(self):
        with self.lock:
            targets = dict(self.auto)
            targets.update(self.cities)
        print(color(f"  {'WS':<12}{'CIUDAD':<22}{'ORIGEN':<10}{'TEMP':>8}  ESTADO", "bold"))
        for ws, city in sorted(targets.items()):
            r = self.last.get(ws, {})
            origin = "manual" if ws in self.cities else "registro"
            temp = f"{r['temp']:.1f}ºC" if r.get("temp") is not None else "-"
            st = r.get("error") or (f"ALERTA: {r['reason']}" if r.get("alert") else (r.get("desc") or "-"))
            print(color(f"  {ws:<12}{city[:21]:<22}{origin:<10}{temp:>8}  {st}", "red" if r.get("alert") else None))
        if self.paused.is_set():
            print(color("  Consultas a OpenWeather EN PAUSA (opción [6] para reanudarlas)", "yellow"))
        print(f"  OpenWeather: {'OK' if self.svc[0] else (self.svc[1] or '...')} · API_Central: "
              f"{self.cfg['api_central']} ({'OK' if self.api_ok else 'sin conexión'})")

    def menu(self):
        if not sys.stdin or not sys.stdin.isatty():
            while True:
                time.sleep(3600)
        while True:
            print(color("\n  [1]Ver WS y clima  [2]Asignar/cambiar ciudad de una WS  [3]Quitar ciudad manual"
                        "  [4]API key OpenWeather  [5]URL API_Central  [6]"
                        + ("Reanudar" if self.paused.is_set() else "Pausar") + " consultas  [0]Salir", "cyan"),
                  flush=True)
            try:
                op = input("  Opción: ").strip()
            except EOFError:
                return
            if op == "1":
                self.show()
            elif op == "2":
                ws = input("  ID de la WS: ").strip()
                city = input("  Ciudad (p. ej. Alicante, Oslo,NO o SIM:-3): ").strip()
                if ws and city:
                    with self.lock:
                        self.cities[ws] = city
                    self.save_cities()
                    say(f"{ws} → {city} (se aplica en el próximo ciclo, sin reiniciar)", "cyan")
            elif op == "3":
                ws = input("  ID de la WS: ").strip()
                with self.lock:
                    removed = self.cities.pop(ws, None)
                if removed:
                    self.save_cities()
                    say(f"{ws}: ciudad manual eliminada (usará la de su registro, si la tiene)", "cyan")
            elif op == "4":
                k = input("  API key de OpenWeather: ").strip()
                if k:
                    self.cfg["openweather_api_key"] = k
                    self.save_config()
                    say("API key guardada en el fichero de configuración", "cyan")
            elif op == "5":
                u = input(f"  URL de API_Central [{self.cfg['api_central']}]: ").strip()
                if u:
                    self.cfg["api_central"] = u.rstrip("/")
                    self.api_ok = None
                    self.save_config()
                    say(f"API_Central → {self.cfg['api_central']}", "cyan")
            elif op == "6":
                if self.paused.is_set():
                    self.paused.clear()
                    say(f"Consultas a OpenWeather REANUDADAS (cada {self.args.interval:g} s)", "green")
                else:
                    self.paused.set()
                    say("Consultas a OpenWeather EN PAUSA: no se gastan llamadas del API key "
                        "(las ciudades SIM: se siguen evaluando)", "yellow")
            elif op == "0":
                return


def main():
    ap = argparse.ArgumentParser(description="WM_W - Weather Control Office")
    ap.add_argument("--api-central", default=env("API_CENTRAL_URL", "http://localhost:8080"))
    ap.add_argument("--api-key", default=env("OPENWEATHER_API_KEY"), help="API key de OpenWeather")
    ap.add_argument("--config", default=env("WM_W_CONFIG", "wm_w_config.json"))
    ap.add_argument("--cities", default=env("WM_W_CITIES", "ciudades.txt"))
    ap.add_argument("--interval", type=float, default=float(env("WM_W_INTERVAL", 4)))
    ap.add_argument("--openweather", default=env("OPENWEATHER_URL", "https://api.openweathermap.org/data/2.5/weather"))
    ap.add_argument("--ip", default=env("WM_W_IP"), help="IP a mostrar en la auditoría")
    ap.add_argument("--paused", action="store_true", default=env("WM_W_PAUSED", "0") == "1",
                    help="arrancar con las consultas a OpenWeather en pausa (se reanudan con la opción [6])")
    args = ap.parse_args()
    print(color("=" * 64, "cyan"))
    print(color("  WM_W · Weather Control Office", "bold"))
    print(color("=" * 64, "cyan"), flush=True)
    w = WeatherOffice(args)
    say(f"API_Central: {w.cfg['api_central']} · ciudades: {args.cities} ({w.describe(w.cities)}) · "
        f"consulta cada {args.interval:g} s", "cyan")
    if os.path.exists("/.dockerenv") and any(h in w.cfg["api_central"] for h in ("localhost", "127.0.0.1")):
        say("AVISO: dentro de Docker 'localhost' es el propio contenedor, no API_Central. El clima NO llegará "
            "al Front: indica la URL de Railway con la opción [5] o con -e API_CENTRAL_URL=...", "yellow")
    threading.Thread(target=w.loop, daemon=True).start()
    try:
        w.menu()
    except KeyboardInterrupt:
        pass
    print("\nWM_W detenido.")


if __name__ == "__main__":
    main()
