import argparse
import json
import os
import socket
import sqlite3
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from wm_common import (T_CMD, T_EVT, T_FO, T_REQ, T_STATUS, ConnectionClosed, FramedConn, ProtocolError,
                       color, connect_kafka, env, log, new_id, poll_json, split_msg)

HEARTBEAT_TIMEOUT = 3.5     # s sin latido del monitor -> DESCONECTADA
START_TIMEOUT = 6           # s esperando START_ACK del engine
MAX_REQ_AGE = 20            # s: peticiones más antiguas (p.ej. enviadas con la Central caída) se rechazan

AVAILABLE, WATERING, LEAK, OUT, DISCONNECTED = "AVAILABLE", "WATERING", "LEAK", "OUT_OF_SERVICE", "DISCONNECTED"
LABEL = {AVAILABLE: "Available", WATERING: "Watering", LEAK: "Leak", OUT: "Out of Service",
         DISCONNECTED: "Disconnected"}
# Fondo de color para el panel de terminal
BG = {AVAILABLE: "\033[42;30m", WATERING: "\033[42;30;5m", LEAK: "\033[41;97m",
      OUT: "\033[48;5;208;30m", DISCONNECTED: "\033[100;97m"}


# Carpeta con la interfaz web (archivos independientes del código Python)
WEB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
WEB_FILES = {"/": ("panel.html", "text/html; charset=utf-8"),
             "/panel.html": ("panel.html", "text/html; charset=utf-8"),
             "/panel.css": ("panel.css", "text/css; charset=utf-8"),
             "/panel.js": ("panel.js", "application/javascript; charset=utf-8")}

# Últimos eventos para el apartado "Eventos en tiempo real" del panel web
EVENTS = deque(maxlen=200)


def add_event(msg, col=None):
    EVENTS.append({"ts": time.strftime("%H:%M:%S"), "msg": msg, "col": col})


def say(msg, col=None):
    log("CENTRAL", msg, col)
    add_event(msg, col)


# ============================================================================ base de datos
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
            c.commit()

    def q(self, sql, args=()):
        with self.lock:
            cur = self.conn.execute(sql, args)
            self.conn.commit()
            return cur.fetchall()


# ============================================================================ estado de una WS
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

    def state(self):
        if not self.connected:
            return DISCONNECTED
        if self.health == "KO":
            return LEAK
        if self.blocked:
            return OUT
        if self.session:
            return WATERING
        return AVAILABLE


# ============================================================================ Central
class Central:
    def __init__(self, args):
        self.args = args
        self.db = DB(args.db)
        self.lock = threading.RLock()
        self.ws = {}
        self.pending = {}         # req_id -> petición esperando START_ACK
        self.interrupted = {}     # req_id -> sesión cortada por fuga/desconexión (falta el END)
        self.bus = None
        self.load_from_db()

    # ------------------------------------------------------------------ arranque
    def load_from_db(self):
        """Punto 1 de la mecánica: al arrancar se muestran las WS registradas como DESCONECTADAS."""
        for ws_id, loc, blocked in self.db.q("SELECT id, location, blocked FROM ws"):
            self.ws[ws_id] = WS(ws_id, loc, bool(blocked))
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

    # ------------------------------------------------------------------ Kafka
    def kafka_thread(self):
        self.bus = connect_kafka(self.args.kafka, "wm-central", say)
        threading.Thread(target=self.consume, args=([T_REQ], "wm-central-req"), daemon=True).start()
        threading.Thread(target=self.consume, args=([T_EVT], "wm-central-evt"), daemon=True).start()


#Creamos la base de datos.

connection = sqlite3.connect('wmcentral.db', check_same_thread = False)
cursor = connection.cursor()

cursor.execute(
    ''' CREATE TABLE IF NOT EXISTS stations(
            id TEXT,
            status TEXT,
            location TEXT)
    ''')
connection.commit()



HEADER = 64
PORT = 5050
SERVER = '0.0.0.0'
ADDR = (SERVER, PORT)
FORMAT = 'utf-8'
FIN = "FIN"
MAX_CONEXIONES = 10
REGISTRO = "REGISTRO"

def handle_client(conn, addr):
    print(f"[NUEVA CONEXION] Estación conectada desde: {addr}")

    connected = True
    while connected:
        msg_length = conn.recv(HEADER).decode(FORMAT)
        if msg_length:
            msg_length = int(msg_length)
            msg = conn.recv(msg_length).decode(FORMAT)
            if msg == FIN:
                connected = False
                print(f"[DESCONEXIÓN] La estación {addr} ha solicitado finalizar la conexión")
                break
            
            print(f"[MENSAJE] Mensaje recibido de la estación [{addr}]: {msg}")
            
            if REGISTRO in msg:
                splitted = msg.split('#')
                if len(splitted)>=3:
                    ws_id = splitted[1]
                    location = splitted[2]
                    cursor.execute("INSERT OR REPLACE INTO stations VALUES (?, ?, ?)", (ws_id, "Available" ,location))
                    connection.commit()
                    print(f"[BASE DE DATOS] Estación '{ws_id}' registrada en la ubicación '{location}'")
                    conn.send(f"[REGISTRADO] Estación {ws_id} registrada correctamente".encode(FORMAT))
                else:
                    conn.send("[ERR_REGISTRO] Formato inválido. Uso: REGISTRO#ID#UBICACION".encode(FORMAT))
            else:
                conn.send(f"CENTRAL OK: mensaje recibido: {msg}".encode(FORMAT))
    print(f"[FIN_CONEXION] Cerrando conexión con {addr}.")
    conn.close()
    
        

def start():
    server.listen()
    print(f"[ESCUCHANDO] Servidor a la escucha en el puerto {PORT}")
    CONEX_ACTIVAS = threading.active_count()-1
    print(CONEX_ACTIVAS)
    while True:
        conn, addr = server.accept()
        CONEX_ACTIVAS = threading.active_count()
        if (CONEX_ACTIVAS <= MAX_CONEXIONES): 
            thread = threading.Thread(target=handle_client, args=(conn, addr))
            thread.start()
            print(f"[CONEXIONES ACTIVAS] {CONEX_ACTIVAS}")
            print("CONEXIONES RESTANTES PARA CERRAR EL SERVICIO", MAX_CONEXIONES-CONEX_ACTIVAS)
        else:
            print("[ADVERTENCIA] Demasiadas conexiones simultáneas.")
            conn.send("Demasiadas conexiones activas. Inténtelo de nuevo más tarde.".encode(FORMAT))
            conn.close()
            CONEX_ACTUALES = threading.active_count()-1
        

######################### MAIN ##########################


server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.bind(ADDR)

print("[INICIANDO] Servidor WM_Central inicializándose...")

start()




