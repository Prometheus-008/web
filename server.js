const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server);
app.use(express.static('public'));
// Also serve the index.html kept next to this file (the static public/ folder
// used by the deploy zip takes priority when it exists).
app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));

const MAX = 5;
const KEY = process.env.YT_API_KEY;
const rooms = new Map(); // key -> { users: Map, queue, now, votes }

app.get('/search', async (req, res) => {
  if (!KEY) return res.status(503).json({ error: 'No YT_API_KEY set. Paste a YouTube link instead.' });
  const qs = new URLSearchParams({
    part: 'snippet', type: 'video', videoCategoryId: '10', videoEmbeddable: 'true',
    maxResults: '6', q: String(req.query.q || ''), key: KEY
  });
  try {
    const r = await fetch('https://www.googleapis.com/youtube/v3/search?' + qs);
    const data = await r.json();
    if (!r.ok) throw new Error();
    res.json(data.items.map(i => ({ id: i.id.videoId, title: i.snippet.title })));
  } catch {
    res.status(502).json({ error: 'YouTube search failed. Check your key or quota.' });
  }
});

io.on('connection', socket => {
  let name, room, R;
  const say = (from, text, color, sid) => io.to(room).emit('chat', { from, text, color, sid, at: Date.now() });
  const need = () => Math.ceil(R.users.size / 2);
  const people = () => io.to(room).emit('users', Object.fromEntries(R.users));
  const sync = () => io.to(room).emit('music', {
    now: R.now, queue: R.queue, votes: R.votes.size, need: need(), elapsed: R.now ? (Date.now() - R.now.start) / 1000 : 0
  });
  const next = () => {
    const t = R.queue.shift();
    R.votes.clear();
    R.now = t ? { ...t, start: Date.now() } : null;
    sync();
  };

  socket.on('join', (d, ack) => {
    if (room || typeof ack !== 'function') return;
    const n = String(d?.name || '').trim().slice(0, 20);
    const r = (d?.type === 'call' ? 'call:' : 'chat:') + String(d?.room || 'lobby').trim().slice(0, 30);
    if (!n) return ack({ error: 'Enter a name.' });
    const found = rooms.get(r) || { users: new Map(), queue: [], now: null, votes: new Set() };
    if (found.users.size >= MAX) return ack({ error: 'Room is full (5 max).' });
    name = n; room = r; R = found;
    rooms.set(room, R);
    const peers = [...R.users.keys()];
    const used = [...R.users.values()].map(u => u.color);
    const color = ['#4dd2ff', '#ff6ec7', '#7dff6b', '#ffd54d', '#b692ff'].find(c => !used.includes(c));
    R.users.set(socket.id, { name, color, mic: false, video: false });
    socket.join(room);
    ack({ peers });
    people();
    say('SYSTEM', name + ' joined.');
    sync();
  });

  socket.on('chat', text => {
    const t = String(text || '').trim().slice(0, 500);
    if (!room) return;
    socket.to(room).emit('typing', { id: socket.id, name, on: false });
    if (t) say(name, t, R.users.get(socket.id).color, socket.id);
  });

  // Typing indicators are relayed to everyone else in the room.
  socket.on('typing', on => {
    if (room) socket.to(room).emit('typing', { id: socket.id, name, on: !!on });
  });

  socket.on('signal', d => {
    if (R?.users.has(d?.to)) io.to(d.to).emit('signal', { from: socket.id, data: d.data });
  });

  socket.on('add', t => {
    if (!room || !/^[\w-]{11}$/.test(t?.id) || R.queue.length >= 30) return;
    R.queue.push({ id: t.id, title: String(t.title || t.id).slice(0, 120) });
    R.now ? sync() : next();
  });

  socket.on('state', d => {
    const u = R?.users.get(socket.id);
    if (u) { u.mic = !!d?.mic; u.video = !!d?.video; people(); }
  });

  const tally = () => (R.votes.size >= need() && R.now ? next() : sync());
  socket.on('vote', () => { if (R?.now) { R.votes.add(socket.id); tally(); } });

  // id check stops 5 clients from skipping 5 songs
  socket.on('done', id => { if (R?.now?.id === id) next(); });

  socket.on('disconnect', () => {
    if (!room) return;
    R.users.delete(socket.id);
    R.votes.delete(socket.id);
    io.to(room).emit('left', socket.id);
    if (!R.users.size) return rooms.delete(room);
    people();
    say('SYSTEM', name + ' left.');
    tally();
  });
});

server.listen(process.env.PORT || 3000, () => console.log('http://localhost:' + (process.env.PORT || 3000)));
