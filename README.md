```mermaid
graph LR
    classDef research fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#01579b;
    classDef impl fill:#e8f5e9,stroke:#388e3c,stroke-width:2px,color:#1b5e20;

    subgraph FASE1["FASE 1: RESEARCH (07/Sep - 03/Oct)"]
        A["<b>Semana 1 (07/Sep)</b><br>Análisis de Requisitos y Sockets"]:::research --> B["<b>Semana 2 (14/Sep)</b><br>Modelado BD SQLite y Tramas Protocolo"]:::research
        B --> C["<b>Semana 3 (21/Sep)</b><br>Investigación Event Streaming (Kafka)"]:::research
        C --> D["<b>Semana 4 (28/Sep)</b><br>Despliegue Cloud (Docker & Railway)"]:::research
    end

    subgraph FASE2["FASE 2: IMPLEMENTACIÓN (04/Oct - 01/Nov)"]
        E["<b>Semana 5 (04/Oct)</b><br>Módulo Central (WM_Central)"]:::impl --> F["<b>Semana 6 (11/Oct)</b><br>Estaciones Engine y Monitor"]:::impl
        F --> G["<b>Semana 7 (18/Oct)</b><br>Field Operators e Integración"]:::impl
        G --> H["<b>Semana 8 (25/Oct)</b><br>Pruebas, Memoria y Entrega"]:::impl
    end

    D --> E
```

# WaterManagement · Release 2 (API REST y seguridad)

## Arquitectura

```mermaid
graph LR
    subgraph CLOUD["Cloud (Railway)"]
        REG["WM_Registry<br>API REST HTTPS"]
        C["WM_Central<br>sockets TLS + SQLite"]
        API["API_Central<br>API REST"]
        K[("Kafka")]
        F["WM_Front<br>Node.js"]
    end
    subgraph PC1["PC laboratorio 1"]
        FO["WM_FO"]
        W["WM_W"]
    end
    subgraph PC2["PC laboratorio 2"]
        M["WM_WS_M"]
        E["WM_WS_E"]
    end
    OW["OpenWeather"]
    M -- "HTTPS: alta / baja / token" --> REG
    M -- "socket TLS: AUTH#id#token → clave" --> C
    C -- "HTTPS: validar token" --> REG
    E -- "Kafka (Fernet, clave por WS)" --- K
    C --- K
    FO --- K
    API --- K
    W -- "REST: PUT /api/weather" --> API
    W -- "REST" --> OW
    F -- "navegador → REST" --> API
    M --- E
```

| Módulo | Carpeta | Tecnología | Qué hace en la Release 2 |
|---|---|---|---|
| WM_Registry | `WM_Registry/` | Python, HTTPS, SQLite | Alta, baja y renovación de token de las WS. Valida credenciales para la Central |
| WM_Central | `WM_Central/` | Python, sockets TLS, Kafka, SQLite | Autentica las WS con el token, entrega la clave simétrica única por WS, cifra todos los mensajes Kafka con las WS, revoca claves, aplica las alertas climáticas y guarda la auditoría |
| API_Central | `API_Central/` | Python, REST, Kafka | API REST pública. Lee el estado de la Central por Kafka y le reenvía órdenes y alertas. Es independiente: si cae, el riego sigue |
| WM_Front | `WM_Front/` | Node.js | Panel web. Todo lo pide a API_Central |
| WM_W | `WM_W/` | Python | Consulta OpenWeather cada 4 s y notifica alertas/cancelaciones a API_Central |
| WM_WS_M / WM_WS_E | `WM_WS/` | Python | Menú de alta/baja/autenticación; el engine cifra y descifra con la clave de su WS |
| WM_FO | `WM_FO/` | Python | Igual que en la Release 1 (añade su IP a las peticiones para la auditoría) |

### Seguridad

| Canal | Protección |
|---|---|
| WM_WS_M ↔ WM_Registry | HTTPS (TLS 1.2+) con certificado autofirmado + cabecera `X-API-Key`. El token viaja cifrado y en la BD solo se guarda su hash SHA-256 |
| WM_WS_M ↔ WM_Central | Socket seguro TLS (igual que el ejemplo `SocketsSegurosPython`). `AUTH#id#token` → `OK#id#ubicación#bloqueada#alerta#CLAVE` |
| WM_WS_E ↔ WM_Central (Kafka) | **Fernet** (AES-128-CBC + HMAC-SHA256) con una clave distinta por WS. Solo el ID de la WS va en claro para saber qué clave usar |
| Tokens | Aleatorios (`secrets.token_urlsafe`), caducan a los `TOKEN_TTL` s. Si han caducado, el monitor pide uno nuevo al Registry |
| Claves | Generadas por la Central (`Fernet.generate_key`) al autenticar; se guardan en su SQLite, nunca en el código. Revocables desde el Front |

**Por qué Fernet:** es cifrado simétrico **autenticado**: además de ocultar el contenido, el HMAC detecta cualquier mensaje alterado o cifrado con otra clave (protección MITM). Si las claves no coinciden, el descifrado falla y se muestra *"Mensajes no comprensibles"*.

## Variables de entorno

| Variable | Módulos | Ejemplo |
|---|---|---|
| `KAFKA_BOOTSTRAP` | Central, API_Central, WS_E, FO | `host:puerto` |
| `REGISTRY_URL` | Central, WS_M | `https://xxx.proxy.rlwy.net:12345` |
| `REGISTRY_API_KEY` | Registry, Central, WS_M | clave larga aleatoria (no va en el código) |
| `TOKEN_TTL` | Registry | `600` (s) |
| `REGISTRY_TLS` | Registry | `1` (HTTPS propio) o `0` (detrás del HTTPS de Railway) |
| `WM_PORT` | Central | `5050` |
| `WM_CENTRAL` | WS_M | `host:puerto` del socket TLS de la Central |
| `PORT` | API_Central, Front, Registry | lo pone Railway |
| `API_CENTRAL_URL` | Front, WM_W | `https://api-central-xxx.up.railway.app` |
| `OPENWEATHER_API_KEY` | WM_W | o en `wm_w_config.json` / menú |
| `WM_AUDIT` | Central | `audit.log` |

## Despliegue

### Cloud (Railway)

1. **Kafka**: el mismo de la Release 1.
2. **WM_Registry** (raíz `WM_Registry`): variables `REGISTRY_API_KEY`, `TOKEN_TTL=600`, `REGISTRY_TLS=1`. Exponer con **TCP Proxy** al puerto 8443 → URL `https://<host>:<puerto>`.
   *(Alternativa: `REGISTRY_TLS=0` y dominio público HTTP de Railway, que ya sirve HTTPS.)*
3. **WM_Central** (raíz `WM_Central`): `KAFKA_BOOTSTRAP`, `REGISTRY_URL` (puede ser la red privada: `https://wm-registry.railway.internal:8443`), `REGISTRY_API_KEY`. TCP Proxy al puerto 5050. Volumen en `/app` para SQLite, certificado y `audit.log`.
4. **API_Central** (raíz `API_Central`): `KAFKA_BOOTSTRAP`. Dominio público HTTP.
5. **WM_Front** (raíz `WM_Front`): `API_CENTRAL_URL=https://<dominio de API_Central>`. Dominio público HTTP.

### PC 1: operarios y WM_W

```bash
cd WM_FO && docker build -t wm_fo .
docker run -it --rm --network host -e KAFKA_BOOTSTRAP=HOST:PUERTO wm_fo python WM_FO.py --id FO_01 --file solicitudes.txt

cd WM_W && docker build -t wm_w .
cp wm_w_config.example.json wm_w_config.json      # poner el API key y la URL de API_Central
docker run -it --rm --network host -v "$PWD:/app/conf" \
  -e WM_W_CONFIG=conf/wm_w_config.json -e WM_W_CITIES=conf/ciudades.txt wm_w
```

Menú del FO: [1] solicitar riego · [2] ver WS · [3] procesar fichero · [4] parar · [5] reanudar · [6] finalizar riego.

Las ciudades se cambian **sin reiniciar nada** desde el menú de WM_W (opción 2) o editando `ciudades.txt`.

### PC 2: estaciones de riego (una pareja por WS)

```bash
cd WM_WS && docker build -t wm_ws .
docker network create wmnet
# Monitor (menú: [1] alta en Registry, [2] baja, [3] autenticarse en Central, [4] estado)
docker run -it --rm --name ws01m --network wmnet -v "$PWD/data:/app/data" \
  -e REGISTRY_API_KEY=... wm_ws python WM_WS_M.py --id WS01 --location Alicante \
  --central HOST:PUERTO --registry https://HOST:PUERTO
# Engine (menú: r regar, f finalizar, k KO, c alterar clave local, s estado)
docker run -it --rm --network wmnet -v "$PWD/edata:/app/data" wm_ws \
  python WM_WS_E.py --kafka HOST:PUERTO --monitor ws01m:6000
```

`--auto` en el monitor hace el alta sin usar el menú. Las credenciales se guardan en `data/` y al reiniciar el monitor se reautentica solo.

## Cómo probar cada punto de la guía de corrección

| Punto | Prueba |
|---|---|
| Registro seguro | Monitor → opción 1. Postman: colección `postman/collections/WM_Registry...` (desactivar la verificación SSL por ser autofirmado) |
| WS no registrada | Dar de baja la WS desde Postman (`DELETE /api/ws/WS01`): la Central le retira la clave. En el monitor, opción 3: la Central la deniega (`NOT_REGISTERED`) |
| Token caducable | `TOKEN_TTL=60`; tras caducar, el monitor lo renueva automáticamente al reautenticarse |
| Clave única por WS | El Front muestra la huella de la clave de cada WS (son distintas) |
| Cambio de clave en un extremo | Engine → tecla `c`: errores en WM_WS_E, WM_Central y Front. Otra vez `c` → se recupera |
| Revocar claves | Front → «Restaurar claves». La WS queda fuera de servicio hasta la opción 3 del monitor |
| Clima | WM_W → opción 2 → poner una ciudad con helada (o `SIM:-3`). La WS para; si estaba regando, termina y luego queda fuera de servicio. Volver a una ciudad templada → se restaura |
| OpenWeather caído | API key incorrecta o sin red en WM_W → «Imposible acceder al clima…» en Central y Front |
| Auditoría | `WM_Central/audit.log` (JSON Lines), tabla `audit` de SQLite y sección del Front |
| Resiliencia | Parar Front, API_Central, WM_W o WM_Registry: el riego sigue. Si se reinicia la Central con el Registry caído, las WS se reautentican con la caché de tokens |
