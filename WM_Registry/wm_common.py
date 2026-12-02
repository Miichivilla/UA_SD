import hashlib
import json
import os
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone

# 1. utilidades
_COLORS = {
    "red": "\033[91m", "green": "\033[92m", "yellow": "\033[93m", "blue": "\033[94m",
    "cyan": "\033[96m", "orange": "\033[38;5;208m", "gray": "\033[90m", "bold": "\033[1m",
}
_RESET = "\033[0m"
_print_lock = threading.Lock()

def color(text, col=None):
    if not col or col not in _COLORS:
        return str(text)
    return f"{_COLORS[col]}{text}{_RESET}"

def log(tag, msg, col=None):
    """Imprime '[HH:MM:SS] [TAG] mensaje' de forma segura entre hilos."""
    ts = datetime.now().strftime("%H:%M:%S")
    with _print_lock:
        print(f"[{ts}] [{tag}] {color(msg, col)}", flush=True)

def env(name, default=None):
    """Lee una variable de entorno (permite parametrizar sin tocar el código)."""
    v = os.environ.get(name)
    return v if v not in (None, "") else default

def new_id(prefix="R"):
    """Identificador corto y único para peticiones de riego."""
    return f"{prefix}-{uuid.uuid4().hex[:8]}"

def parse_hostport(s, default_port=None):
    """'host:puerto' -> ('host', puerto)."""
    s = str(s).strip()
    if ":" in s:
        h, p = s.rsplit(":", 1)
        return h, int(p)
    if default_port is None:
        raise ValueError(f"Se esperaba host:puerto y se recibió '{s}'")
    return s, int(default_port)

def split_msg(msg):
    """'CODIGO#campo1#campo2' -> ['CODIGO', 'campo1', 'campo2']"""
    return (msg or "").split("#")

def local_ip():
    """IP local de la máquina (la que se usaría para salir a Internet)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))          # UDP: no envía nada, solo elige la interfaz
        return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        s.close()

def sha256(text):
    return hashlib.sha256(str(text).encode("utf-8")).hexdigest()

# ============================================================================ 2. sockets
# Trama:  <STX> DATA <ETX> <LRC>     LRC = XOR byte a byte de DATA
# El receptor responde con <ACK> si el LRC es correcto o <NACK> si no (el emisor reintenta).
STX, ETX, ACK, NACK = b"\x02", b"\x03", b"\x06", b"\x15"
FORMAT = "utf-8"
MAX_DATA = 4096
MAX_RETRIES = 3

class ConnectionClosed(Exception):
    """El otro extremo ha cerrado la conexión."""

class ProtocolError(Exception):
    """Trama mal formada, LRC incorrecto repetidamente o respuesta inesperada."""

class BusError(Exception):
    """Error de Kafka."""

def lrc(data: bytes) -> int:
    x = 0
    for b in data:
        x ^= b
    return x

def build_frame(text: str) -> bytes:
    data = text.encode(FORMAT)
    return STX + data + ETX + bytes([lrc(data)])

class FramedConn:
    """Conexión TCP que intercambia mensajes de texto empaquetados en tramas.
    Los protocolos de la práctica son siempre 'pregunta -> respuesta', así que no
    hay dos mensajes cruzándose a la vez por el mismo socket.
    Funciona igual sobre un socket normal o sobre un socket TLS (ssl.SSLSocket)."""

    def __init__(self, sock, peer=None):
        self.sock = sock
        self.peer = peer
        self.buf = b""
        self.lock = threading.Lock()

    # -- lectura de bytes con timeout
    def _read(self, n, timeout):
        self.sock.settimeout(timeout)
        while len(self.buf) < n:
            chunk = self.sock.recv(1024)          # socket.timeout (=TimeoutError) si vence
            if not chunk:
                raise ConnectionClosed("conexión cerrada por el otro extremo")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def _read_frame(self, timeout):
        # 1) buscar STX (se descarta cualquier basura previa)
        while self._read(1, timeout) != STX:
            pass
        # 2) leer hasta ETX
        data = b""
        while True:
            b = self._read(1, timeout)
            if b == ETX:
                break
            data += b
            if len(data) > MAX_DATA:
                raise ProtocolError("trama demasiado larga")
        # 3) LRC
        return data, self._read(1, timeout)[0]

    # -- API pública
    def send(self, text, timeout=5):
        """Envía una trama y espera su ACK (reintenta si llega NACK)."""
        frame = build_frame(text)
        for _ in range(MAX_RETRIES):
            self.sock.sendall(frame)
            if self._read(1, timeout) == ACK:
                return
        raise ProtocolError("el receptor rechazó la trama (NACK) repetidamente")

    def recv(self, timeout=None):
        """Espera una trama, comprueba el LRC y responde ACK/NACK. Devuelve el texto."""
        for _ in range(MAX_RETRIES):
            data, rx_lrc = self._read_frame(timeout)
            if lrc(data) == rx_lrc:
                self.sock.sendall(ACK)
                return data.decode(FORMAT)
            self.sock.sendall(NACK)
        raise ProtocolError("LRC incorrecto repetidamente")

    def request(self, text, timeout=5):
        """send() + recv() de la respuesta."""
        with self.lock:
            self.send(text, timeout)
            return self.recv(timeout)

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

def connect(host, port, timeout=5, ssl_ctx=None):
    """Abre una conexión TCP. Si se pasa ssl_ctx, la conexión va cifrada con TLS (socket seguro)."""
    s = socket.create_connection((host, int(port)), timeout=timeout)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    if ssl_ctx is not None:
        s = ssl_ctx.wrap_socket(s, server_hostname=host)
    return FramedConn(s, (host, port))

# ============================================================================ 3. seguridad
# --- 3.1 TLS (sockets seguros y HTTPS) --------------------------------------
# Igual que en el ejemplo de sockets seguros de la asignatura: el servidor carga un certificado
# (autofirmado) y el cliente envuelve el socket con wrap_socket(). El certificado NO está en el
# código: se genera la primera vez que arranca el servidor (o se le indica uno por variable de entorno).
def ensure_cert(cert_path, key_path, common_name="WaterManagement"):
    """Genera un certificado autofirmado (RSA 2048, 10 años) si todavía no existe."""
    if os.path.exists(cert_path) and os.path.exists(key_path):
        return
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COUNTRY_NAME, "ES"),
                      x509.NameAttribute(NameOID.LOCALITY_NAME, "Alicante"),
                      x509.NameAttribute(NameOID.ORGANIZATION_NAME, "UA - SD"),
                      x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
    now = datetime.now(timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(days=1)).not_valid_after(now + timedelta(days=3650))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost"), x509.DNSName(common_name)]),
                           critical=False)
            .sign(key, hashes.SHA256()))
    os.makedirs(os.path.dirname(os.path.abspath(cert_path)), exist_ok=True)
    with open(key_path, "wb") as f:
        f.write(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL,
                                  serialization.NoEncryption()))
    with open(cert_path, "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))
    try:
        os.chmod(key_path, 0o600)
    except OSError:
        pass

def server_ssl_context(cert_path, key_path, common_name="WaterManagement"):
    ensure_cert(cert_path, key_path, common_name)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(cert_path, key_path)
    return ctx

def client_ssl_context(cafile=None):
    """Contexto TLS de cliente. Si se indica 'cafile' (el certificado del servidor) se verifica;
    si no, se acepta el certificado autofirmado sin verificar (como en el ejemplo de la asignatura).
    El canal va cifrado en ambos casos."""
    if cafile:
        ctx = ssl.create_default_context(cafile=cafile)
        ctx.check_hostname = False          # certificado autofirmado: el CN puede no coincidir con el host
        return ctx
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    return ctx

# --- 3.2 Cifrado simétrico de los mensajes (Fernet = AES-128-CBC + HMAC-SHA256) ---
try:
    from cryptography.fernet import Fernet, InvalidToken
except ImportError:            # el FO no necesita cifrado
    Fernet = None
    InvalidToken = Exception

class CryptoError(Exception):
    """Mensaje que no se puede descifrar (clave distinta, mensaje alterado o mal formado)."""

def new_key():
    """Clave simétrica nueva (32 bytes aleatorios en base64)."""
    return Fernet.generate_key().decode()

def key_fingerprint(key):
    """Huella corta de una clave, para mostrarla sin revelar la clave."""
    return sha256(key)[:10] if key else ""

def encrypt_obj(key, obj):
    obj = dict(obj)
    obj.setdefault("ts", time.time())
    return Fernet(key.encode()).encrypt(json.dumps(obj).encode(FORMAT)).decode()

def decrypt_obj(key, token):
    try:
        return json.loads(Fernet(key.encode()).decrypt(token.encode()).decode(FORMAT))
    except (InvalidToken, ValueError, TypeError, AttributeError) as e:
        raise CryptoError(f"mensaje no comprensible ({e.__class__.__name__})")

def seal(ws_id, key, obj):
    """Sobre que viaja por Kafka: solo el ID de la WS va en claro (para saber qué clave usar)."""
    return {"ws": ws_id, "enc": encrypt_obj(key, obj)}

def unseal(key, envelope):
    if not key:
        raise CryptoError("no hay clave de cifrado para esta WS")
    m = decrypt_obj(key, envelope.get("enc", ""))
    if m.get("ws") != envelope.get("ws"):
        raise CryptoError("el ID del sobre no coincide con el del mensaje")
    return m

# --- 3.3 Cliente HTTP/HTTPS con JSON (Registry, API_Central, OpenWeather) ----
class HttpUnavailable(Exception):
    """No se pudo conectar con el servidor HTTP."""

def http_json(method, url, body=None, headers=None, timeout=5, ssl_ctx=None):
    """Petición HTTP(S) con cuerpo JSON. Devuelve (código, dict). Lanza HttpUnavailable si no conecta."""
    data = json.dumps(body).encode() if body is not None else None
    h = {"Accept": "application/json"}
    if data is not None:
        h["Content-Type"] = "application/json"
    h.update(headers or {})
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    if url.startswith("https") and ssl_ctx is None:
        ssl_ctx = client_ssl_context()
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ssl_ctx if url.startswith("https") else None) as r:
            raw = r.read()
            code = r.status
    except urllib.error.HTTPError as e:
        raw, code = e.read(), e.code
    except (urllib.error.URLError, OSError, ValueError) as e:
        raise HttpUnavailable(str(getattr(e, "reason", e)))
    try:
        return code, json.loads(raw.decode() or "{}")
    except ValueError:
        return code, {"raw": raw.decode(errors="replace")}

# ============================================================================ 4. Kafka
T_REQ = "wm.requests"        # FO / WS (riego manual) -> Central : REQ; FO -> Central : PAUSE, RESUME, STOP
T_CMD = "wm.ws.commands"     # Central -> Engine : START, STOP, PAUSE, RESUME, BLOCK, ACTIVATE, DENIED,
                             #                     WEATHER_ALERT, WEATHER_OK, HB_ACK (cifrados)
T_EVT = "wm.ws.events"       # Engine -> Central : START_ACK/NACK, TELEMETRY, PAUSED, RESUMED, END, HB (cifrados)
T_FO = "wm.fo.notify"        # Central -> FO : INFO, AUTHORIZED, DENIED, TELEMETRY, INCIDENT, PAUSED, RESUMED,
                             #                 CTRL_ERR, END
T_STATUS = "wm.status"       # Central -> todos : estado de todas las WS cada segundo (latido)
T_STATE = "wm.central.state" # Central -> API_Central : foto completa del estado (cada segundo)
T_CTL = "wm.central.ctl"     # API_Central -> Central : órdenes del Front y alertas de WM_W
ALL_TOPICS = [T_REQ, T_CMD, T_EVT, T_FO, T_STATUS, T_STATE, T_CTL]

try:
    from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition, OFFSET_END
    from confluent_kafka.admin import AdminClient, NewTopic
except ImportError:            # permite importar el módulo sin Kafka (p. ej. el Monitor o el Registry)
    Producer = None


class KafkaBus:
    def __init__(self, bootstrap, client_id="wm"):
        if Producer is None:
            raise BusError("falta la librería confluent-kafka (pip install confluent-kafka)")
        self.bootstrap = bootstrap
        self.client_id = client_id
        self.admin = AdminClient({"bootstrap.servers": bootstrap})
        try:
            self.admin.list_topics(timeout=5)          # comprueba que el broker responde
        except KafkaException as e:
            raise BusError(f"broker no disponible: {e}")
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "client.id": client_id,
            "acks": "all",
            "enable.idempotence": True,               # sin duplicados al reintentar
            "message.timeout.ms": 15000,
            "message.max.bytes": 2000000,
        })

    def ensure_topics(self):
        # los latidos y la foto del estado no hace falta guardarlos mucho tiempo
        cfg = {T_STATUS: {"retention.ms": "60000"}, T_STATE: {"retention.ms": "60000"},
               T_CTL: {"retention.ms": "600000"}}
        new = [NewTopic(t, num_partitions=1, replication_factor=1, config=cfg.get(t, {}))
               for t in ALL_TOPICS]
        for t, fut in self.admin.create_topics(new).items():
            try:
                fut.result(10)
            except KafkaException as e:
                if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise

    @staticmethod
    def _encode(obj):
        obj = dict(obj)
        obj.setdefault("ts", time.time())
        return json.dumps(obj).encode(FORMAT)

    def send(self, topic, obj, key=None):
        """Envío asíncrono (telemetría, latidos)."""
        self.producer.produce(topic, self._encode(obj), key=key)
        self.producer.poll(0)

    def send_sync(self, topic, obj, key=None, timeout=5):
        """Envío confirmado por el broker. Devuelve True/False (nunca lanza excepción)."""
        res = {}

        def cb(err, _msg):
            res["err"] = err
        try:
            self.producer.produce(topic, self._encode(obj), key=key, on_delivery=cb)
        except Exception:
            return False
        end = time.time() + timeout
        while "err" not in res and time.time() < end:
            self.producer.poll(0.1)
        return "err" in res and res["err"] is None

    def tail_consumer(self, topics):
        """Consumidor que empieza en el FINAL de los topics (solo mensajes nuevos)."""
        c = Consumer({"bootstrap.servers": self.bootstrap, "group.id": f"tail-{uuid.uuid4().hex}",
                      "enable.auto.commit": False, "auto.offset.reset": "latest"})
        parts = []
        md = c.list_topics(timeout=10)
        for t in topics:
            for p in md.topics[t].partitions:
                parts.append(TopicPartition(t, p, OFFSET_END))
        c.assign(parts)
        return c

    def group_consumer(self, topics, group):
        """Consumidor con grupo: guarda por dónde va (offset). Si el proceso se cae,
        al volver continúa donde lo dejó -> no se pierde ningún mensaje."""
        c = Consumer({"bootstrap.servers": self.bootstrap, "group.id": group,
                      "enable.auto.commit": True, "auto.offset.reset": "earliest"})
        c.subscribe(topics)
        return c

def poll_json(consumer, timeout=1.0):
    """Devuelve (dict, raw) o (None, None) si no hay mensaje."""
    msg = consumer.poll(timeout)
    if msg is None or msg.error():
        return None, None
    raw = msg.value()
    try:
        return json.loads(raw.decode(FORMAT)), raw
    except Exception:
        return None, raw

def connect_kafka(bootstrap, client_id, say):
    """Reintenta hasta conectar con Kafka. 'say' es la función de log del módulo."""
    warned = False
    while True:
        try:
            bus = KafkaBus(bootstrap, client_id)
            bus.ensure_topics()
            say(f"Conectado a Kafka ({bootstrap})", "green")
            return bus
        except Exception as e:
            if not warned:
                say(f"Imposible conectar con Kafka ({bootstrap}): {e}. Reintentando...", "red")
                warned = True
            time.sleep(3)
