const http = require('http');
const net = require('net');
const { WebSocketServer, createWebSocketStream } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = (process.env.UUID || '88e5eeee-8ec2-473d-bfcb-287b8ba773b6').replace(/-/g, '');
const DOMAINS = (process.env.DOMAINS || 'railway-node-production-7ff088ab.up.railway.app,empowering-cat-production-c199e667.up.railway.app,railway-node-7ofs.onrender.com').split(',').map(s => s.trim()).filter(Boolean);
const NAMES = (process.env.NAMES || '美国加利福尼亚机房,新加坡机房,Render新加坡免费').split(',').map(s => s.trim()).filter(Boolean);

function nodeLink(domain, name) {
  const uuid = process.env.UUID || '88e5eeee-8ec2-473d-bfcb-287b8ba773b6';
  return `vless://${uuid}@${domain}:443?encryption=none&security=tls&type=ws&host=${domain}&path=%2Fws#${encodeURIComponent(name)}`;
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/') { res.writeHead(200, {'Content-Type':'text/plain'}); res.end('ok'); return; }
  if (url.pathname === '/sub') {
    const domains = DOMAINS.length ? DOMAINS : [req.headers.host];
    const lines = domains.map((d, i) => nodeLink(d, NAMES[i] || `节点${i+1}`));
    res.writeHead(200, {'Content-Type':'text/plain'});
    res.end(Buffer.from(lines.join('\n')).toString('base64'));
    return;
  }
  res.writeHead(404); res.end('not found');
});

const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, socket, head) => {
  if (new URL(req.url, 'http://x').pathname !== '/ws') { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req));
});

wss.on('connection', ws => {
  ws.once('message', msg => {
    try {
      const buf = Buffer.from(msg);
      if (buf[0] !== 0) throw new Error('version');
      const id = buf.subarray(1, 17).toString('hex');
      if (id !== UUID) throw new Error('uuid');
      let off = 17;
      const addonLen = buf[off]; off += 1 + addonLen;
      const cmd = buf[off]; off += 1;
      if (cmd !== 1) throw new Error('cmd');
      const port = buf.readUInt16BE(off); off += 2;
      const atyp = buf[off]; off += 1;
      let host;
      if (atyp === 1) { host = [...buf.subarray(off, off+4)].join('.'); off += 4; }
      else if (atyp === 2) { const len = buf[off]; off += 1; host = buf.subarray(off, off+len).toString(); off += len; }
      else if (atyp === 3) {
        const parts = [];
        for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(off + i*2).toString(16));
        host = parts.join(':'); off += 16;
      } else throw new Error('atyp');
      const payload = buf.subarray(off);
      const queue = [];
      let remoteReady = false;
      const remote = net.connect(port, host, () => {
        remoteReady = true;
        ws.send(Buffer.from([0, 0]));
        if (payload.length) remote.write(payload);
        for (const q of queue) remote.write(q);
      });
      ws.on('message', m => {
        if (remoteReady) remote.write(Buffer.from(m));
        else queue.push(Buffer.from(m));
      });
      remote.on('data', d => { if (ws.readyState === 1) ws.send(d); });
      remote.on('error', () => ws.close());
      remote.on('close', () => ws.close());
      ws.on('close', () => remote.destroy());
    } catch (e) { ws.close(); }
  });
});

server.listen(PORT, () => console.log('listening', PORT));
