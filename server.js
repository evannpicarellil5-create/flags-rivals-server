// Flags Rivals — serveur multijoueur (Render)
// Reproduit les « salons » du jeu : un lobby commun, puis des salons nommés (groupes, matchmaking, parties).
// Chaque joueur publie une « présence » (petit objet JSON fusionné champ par champ) ; le serveur la relaie aux autres
// membres du salon. La partie elle-même est calculée par l'hôte (un des joueurs), le serveur ne fait que relayer.
//
// Protocole (JSON sur WebSocket) :
//   client → serveur : {t:'hello', uid, v}            présentation (identifiant stable du joueur)
//                      {t:'join', room, rid}           entrer dans un salon ('' = lobby)
//                      {t:'leave', room}               quitter un salon
//                      {t:'pres', room, p}             mettre à jour sa présence (fusion des champs)
//   serveur → client : {t:'welcome', peer}             identifiant de cette connexion
//                      {t:'joined', room, rid}         entrée confirmée
//                      {t:'peers', room, peers:[…]}    liste complète (à l'entrée et à chaque arrivée)
//                      {t:'up', room, peer, by, presence}   présence d'un membre mise à jour
//                      {t:'gone', room, peer}          un membre est parti
//                      {t:'err', code, msg}

'use strict';
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 10000;
const MAX_MSG = 512 * 1024;            // taille max d'un message (les instantanés de partie sont les plus gros)
const MAX_ROOMS_PER_PEER = 8;
const MAX_ROOM_MEMBERS = 64;           // le lobby peut monter jusqu'à LOBBY_MAX
const LOBBY_MAX = 2000;
const MAX_MSGS_PER_SEC = 150;

// ---- Origines autorisées (CORS + WebSocket) ----
// itch.io sert les jeux HTML depuis https://html-classic.itch.zone (et d'autres sous-domaines de itch.zone).
const ORIGIN_RULES = [
  /^https:\/\/html-classic\.itch\.zone$/,
  /^https:\/\/([a-z0-9-]+\.)*itch\.zone$/,
  /^https:\/\/([a-z0-9-]+\.)*itch\.io$/,
  /^https:\/\/claude\.ai$/,
  /^https:\/\/([a-z0-9-]+\.)*claudeusercontent\.com$/,
  /^http:\/\/localhost(:\d+)?$/,
  /^http:\/\/127\.0\.0\.1(:\d+)?$/,
];
// Origines en plus via la variable d'environnement ALLOWED_ORIGINS (séparées par des virgules), ex. https://mon-site.fr
const EXTRA = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
function originAllowed(origin){
  if(!origin) return true; // outils hors navigateur (tests) : pas d'en-tête Origin
  if(EXTRA.includes(origin)) return true;
  return ORIGIN_RULES.some(r => r.test(origin));
}
function corsHeaders(origin){
  if(!origin || !originAllowed(origin)) return {};
  return {'Access-Control-Allow-Origin': origin, 'Vary': 'Origin', 'Access-Control-Allow-Methods': 'GET, OPTIONS', 'Access-Control-Allow-Headers': 'Content-Type'};
}

// ---- Salons ----
const rooms = new Map();   // nom → Map(peerId → membre {conn, uid, presence}) ; conn = null pendant une coupure
const conns = new Set();
// Reconnexion : un joueur coupé garde sa place GRACE_MS ; s'il revient avec le même identifiant, personne ne remarque rien
const GRACE_MS = 15000;
const ghosts = new Map();  // peerId → {uid, rooms:Set, timer}

function roomOf(name){ let r = rooms.get(name); if(!r){ r = new Map(); rooms.set(name, r); } return r; }
function send(conn, msg){ if(conn && conn.ws.readyState === 1) conn.ws.send(typeof msg === 'string' ? msg : JSON.stringify(msg)); }
function peerList(r){ return [...r.entries()].map(([peer, m]) => ({peer, by: m.uid, presence: m.presence})); }
function broadcast(r, msg, except){ const s = JSON.stringify(msg); for(const [peer, m] of r) if(peer !== except && m.conn) send(m.conn, s); }

function removeFromRoom(peer, name){
  const r = rooms.get(name); if(!r || !r.has(peer)) return;
  r.delete(peer);
  if(r.size === 0) rooms.delete(name); else broadcast(r, {t: 'gone', room: name, peer});
}
function leaveRoom(conn, name){ conn.rooms.delete(name); removeFromRoom(conn.peer, name); }

function onMessage(conn, raw){
  // limite de débit simple
  const now = Date.now();
  if(now - conn.winT > 1000){ conn.winT = now; conn.winN = 0; }
  if(++conn.winN > MAX_MSGS_PER_SEC) return;
  let m; try { m = JSON.parse(raw); } catch(e){ return; }
  if(!m || typeof m.t !== 'string') return;

  if(m.t === 'hello'){
    if(conn.helloDone) return;
    conn.helloDone = true;
    if(typeof m.uid === 'string' && /^[A-Za-z0-9_-]{4,64}$/.test(m.uid)) conn.uid = m.uid;
    // reprise après une coupure : même identifiant de connexion, mêmes salons, même présence
    const g = typeof m.resume === 'string' ? ghosts.get(m.resume) : null;
    if(g && g.uid === conn.uid){
      clearTimeout(g.timer); ghosts.delete(m.resume);
      conn.peer = m.resume; conn.rooms = g.rooms;
      for(const name of g.rooms){ const r = rooms.get(name); const mem = r && r.get(conn.peer); if(mem) mem.conn = conn; else conn.rooms.delete(name); }
      return send(conn, {t: 'welcome', peer: conn.peer, resumed: true});
    }
    return send(conn, {t: 'welcome', peer: conn.peer, resumed: false});
  }
  if(!conn.helloDone) return;
  const name = typeof m.room === 'string' ? m.room : null;
  if(name === null || name.length > 64 || !/^[A-Za-z0-9_\-]*$/.test(name)) return send(conn, {t: 'err', code: 'bad_room', msg: 'Nom de salon invalide.'});

  if(m.t === 'join'){
    const r = roomOf(name);
    if(!r.has(conn.peer)){
      if(conn.rooms.size >= MAX_ROOMS_PER_PEER) return send(conn, {t: 'err', code: 'too_many_rooms', msg: 'Trop de salons ouverts.'});
      if(r.size >= (name === '' ? LOBBY_MAX : MAX_ROOM_MEMBERS)) return send(conn, {t: 'err', code: 'room_full', msg: 'Salon plein.'});
      r.set(conn.peer, {conn, uid: conn.uid, presence: {}}); conn.rooms.add(name);
    } else r.get(conn.peer).conn = conn;
    send(conn, {t: 'joined', room: name, rid: m.rid});
    broadcast(r, {t: 'peers', room: name, peers: peerList(r)});
    return;
  }
  if(m.t === 'leave'){ leaveRoom(conn, name); return; }
  if(m.t === 'pres'){
    const r = rooms.get(name); const me = r && r.get(conn.peer);
    if(!me || !m.p || typeof m.p !== 'object' || Array.isArray(m.p)) return;
    Object.assign(me.presence, m.p); // fusion champ par champ (comme les salons du jeu)
    broadcast(r, {t: 'up', room: name, peer: conn.peer, by: conn.uid, presence: me.presence});
    return;
  }
}

// ---- HTTP (santé + CORS) ----
const server = http.createServer((req, res) => {
  const origin = req.headers.origin;
  const h = corsHeaders(origin);
  if(req.method === 'OPTIONS'){ res.writeHead(204, h); return res.end(); }
  if(origin && !originAllowed(origin)){ res.writeHead(403, {'Content-Type': 'text/plain; charset=utf-8'}); return res.end('Origine refusée'); }
  if(req.url === '/' || req.url.startsWith('/health')){
    res.writeHead(200, Object.assign({'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store'}, h));
    return res.end(JSON.stringify({ok: true, players: conns.size, rooms: rooms.size}));
  }
  res.writeHead(404, h); res.end();
});

// ---- WebSocket ----
const wss = new WebSocketServer({noServer: true, maxPayload: MAX_MSG, perMessageDeflate: {threshold: 1024}});
server.on('upgrade', (req, socket, head) => {
  if(!originAllowed(req.headers.origin)){ socket.write('HTTP/1.1 403 Forbidden\r\n\r\n'); socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, ws => wss.emit('connection', ws, req));
});
wss.on('connection', ws => {
  const conn = {ws, peer: crypto.randomBytes(9).toString('base64url'), uid: 'anon-' + crypto.randomBytes(6).toString('hex'), rooms: new Set(), alive: true, winT: 0, winN: 0, helloDone: false};
  conns.add(conn);
  // le client envoie {t:'hello'} dès l'ouverture ; sans réponse en 3 s (ancien client), on l'accueille quand même
  setTimeout(() => { if(!conn.helloDone){ conn.helloDone = true; send(conn, {t: 'welcome', peer: conn.peer, resumed: false}); } }, 3000);
  ws.on('message', data => onMessage(conn, data.toString()));
  ws.on('pong', () => { conn.alive = true; });
  ws.on('close', () => {
    conns.delete(conn);
    if(!conn.rooms.size) return;
    // coupure : le joueur garde sa place GRACE_MS (les autres ne voient rien), puis il est retiré des salons
    for(const name of conn.rooms){ const r = rooms.get(name); const mem = r && r.get(conn.peer); if(mem && mem.conn === conn) mem.conn = null; }
    const peer = conn.peer, roomsLeft = conn.rooms;
    ghosts.set(peer, {uid: conn.uid, rooms: roomsLeft, timer: setTimeout(() => { ghosts.delete(peer); for(const name of roomsLeft) removeFromRoom(peer, name); }, GRACE_MS)});
  });
  ws.on('error', () => {});
});
// coupe les connexions mortes (onglet fermé brutalement, réseau perdu)
setInterval(() => { for(const c of conns){ if(!c.alive){ c.ws.terminate(); continue; } c.alive = false; try { c.ws.ping(); } catch(e){} } }, 25000);

server.listen(PORT, () => console.log(`Flags Rivals : serveur prêt sur le port ${PORT}`));
