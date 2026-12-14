const WebSocket = require('ws');
const wss = new WebSocket.Server({ port: 8080 });
const rooms = new Map(); // channel -> Map(clientId, ws)
const meta = new WeakMap();
function send(ws, obj) { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
function roomFor(ch) { if (!rooms.has(ch)) rooms.set(ch, new Map()); return rooms.get(ch); }
wss.on('connection', ws => {
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.type === 'join') {
      if (meta.has(ws)) return;
      const channel = String(m.channel || '1');
      if (!/^[1-5]$/.test(channel)) return send(ws,{type:'error',message:'Invalid channel'});
      const room = roomFor(channel);
      if (room.size >= 5) return send(ws,{type:'error',message:'This channel already has 5 members'});
      const id = String(m.id || ''); if (!id || id.length > 80) return;
      const peers = [...room.keys()]; room.set(id,ws); meta.set(ws,{id,channel});
      send(ws,{type:'joined',count:room.size,peers});
      for (const [otherId, other] of room) if (otherId !== id) send(other,{type:'peer_joined',id});
      return;
    }
    const info = meta.get(ws); if (!info) return;
    if (m.type === 'leave') { ws.close(); return; }
    const room = rooms.get(info.channel); if (!room) return;
    const target = room.get(String(m.to || ''));
    if (!target || target === ws) return;
    if (['offer','answer','ice'].includes(m.type)) send(target,{...m,from:info.id});
  });
  ws.on('close', () => {
    const info = meta.get(ws); if (!info) return;
    const room = rooms.get(info.channel); if (!room) return;
    room.delete(info.id);
    for (const other of room.values()) send(other,{type:'peer_left',id:info.id});
    if (room.size === 0) rooms.delete(info.channel);
  });
});
console.log('Family Talk signaling listening on ws://0.0.0.0:8080');
