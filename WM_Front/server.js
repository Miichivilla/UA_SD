// WM_Front - servidor web del panel de WaterManagement (Node.js, sin dependencias externas).
// Solo sirve la página: TODA la información la obtiene el navegador pidiéndola a API_Central.
// La dirección de API_Central se configura con la variable de entorno API_CENTRAL_URL y se entrega
// al navegador en /config.js (así no está escrita en el código de la página).
const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = process.env.PORT || 3000;
const API_CENTRAL = (process.env.API_CENTRAL_URL || "http://localhost:8080").replace(/\/+$/, "");
const PUBLIC = path.join(__dirname, "public");
const TYPES = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".ico": "image/x-icon",
  ".svg": "image/svg+xml",
};

function send(res, code, body, type) {
  res.writeHead(code, { "Content-Type": type, "Cache-Control": "no-store" });
  res.end(body);
}

const server = http.createServer((req, res) => {
  let url = decodeURIComponent(req.url.split("?")[0]);
  if (req.method !== "GET") return send(res, 405, "Método no permitido", "text/plain; charset=utf-8");
  if (url === "/config.js") {
    return send(res, 200, `window.API_CENTRAL = ${JSON.stringify(API_CENTRAL)};\n`, TYPES[".js"]);
  }
  if (url === "/" || url === "") url = "/panel.html";
  const file = path.normalize(path.join(PUBLIC, url));
  if (!file.startsWith(PUBLIC)) return send(res, 403, "Prohibido", "text/plain; charset=utf-8");
  fs.readFile(file, (err, data) => {
    if (err) return send(res, 404, "No encontrado", "text/plain; charset=utf-8");
    send(res, 200, data, TYPES[path.extname(file)] || "application/octet-stream");
  });
});

server.listen(PORT, () => {
  console.log(`WM_Front escuchando en el puerto ${PORT} · API_Central: ${API_CENTRAL}`);
});
