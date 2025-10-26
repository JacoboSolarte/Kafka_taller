const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PREVIEW_PORT || 8082;
const filePath = path.join(__dirname, 'trends.html');

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/trends.html') {
    fs.readFile(filePath, (err, data) => {
      if (err) {
        res.writeHead(500, { 'Content-Type': 'text/plain' });
        res.end('Error cargando trends.html');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end(data);
    });
  } else {
    fs.readFile(filePath, (err, data) => {
      if (err) {
        res.writeHead(500, { 'Content-Type': 'text/plain' });
        res.end('Error cargando trends.html');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end(data);
    });
  }
});

server.listen(PORT, () => {
  console.log(`Preview server escuchando en http://localhost:${PORT}/trends.html`);
});