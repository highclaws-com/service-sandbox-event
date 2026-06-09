const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;
const API_BASE = process.env.API_BASE || 'http://sandbox_event:8000';

function proxy(req, res) {
    const upstream = new URL(req.url, API_BASE);
    const body = [];
    req.on('data', chunk => body.push(chunk));
    req.on('end', async () => {
        try {
            const response = await fetch(upstream, {
                method: req.method,
                headers: {
                    'content-type': req.headers['content-type'] || 'application/json',
                },
                body: body.length ? Buffer.concat(body) : undefined,
            });
            res.writeHead(response.status, {
                'content-type': response.headers.get('content-type') || 'application/json',
            });
            res.end(Buffer.from(await response.arrayBuffer()));
        } catch (err) {
            res.writeHead(502, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ error: err.message }));
        }
    });
}

const server = http.createServer((req, res) => {
    if (req.url.startsWith('/api/v1/')) {
        proxy(req, res);
        return;
    }

    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
    res.end(fs.readFileSync(path.join(__dirname, 'test.html')));
});

server.listen(PORT, '0.0.0.0', () => {
    console.log(`notification test frontend on ${PORT}`);
    console.log(`proxying API to ${API_BASE}`);
});
