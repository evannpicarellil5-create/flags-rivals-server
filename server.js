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
//
// Joueurs et amis (aucun compte externe : l'identité = identifiant + clé secrète gardés dans le navigateur du joueur) :
//   client → serveur : {t:'hello', uid, key, v:2}       la clé est vérifiée (1re connexion = enregistrement)
//                      {t:'prof', d}                   profil public (pseudo, rang, stats, code ami…)
//                      {t:'find', code, rid}           cherche un joueur par code ami
//                      {t:'profs', uids:[…], rid}      profils publics + en ligne ou non
//                      {t:'top', rid}                  classement (50 meilleurs + sa propre place)
//                      {t:'seed', rows}                classement gardé par le joueur (rétablit les joueurs absents)
//                      {t:'fr', to, kind}              demande d'ami 'req', acceptée 'ok', refusée 'no', retrait 'del'
//                      {t:'mail'}                      « donne-moi mon courrier » (demandes reçues hors ligne)
//   serveur → client : {t:'res', rid, …}               réponse à find / profs / top
//                      {t:'fr', from, kind, at, d}     notification d'ami (d = profil public de l'expéditeur)
//                      {t:'code_taken'}                ce code ami appartient déjà à quelqu'un : en choisir un autre
//                      {t:'id_err'}                    clé secrète incorrecte pour cet identifiant

'use strict';
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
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

// ---- Joueurs : identité, profils publics, codes amis, courrier d'amis, classement ----
// Sauvegardé dans un fichier JSON (DATA_DIR, par défaut à côté du serveur). Sur l'offre gratuite de Render ce fichier
// peut disparaître quand le serveur redémarre : ce n'est pas grave, chaque joueur renvoie son profil et ses demandes
// en attente à sa connexion, et sa liste d'amis est gardée dans son navigateur. Avec un disque Render, tout est permanent.
const DATA_DIR = process.env.DATA_DIR || __dirname;
const DATA_FILE = path.join(DATA_DIR, 'joueurs.json');
const KEYS = new Map();      // uid → empreinte (sha256) de la clé secrète
const PROFILES = new Map();  // uid → {d: profil public, seen}
const CODES = new Map();     // code ami → uid
const MAIL = new Map();      // uid → [{from, kind, at}]  (courrier pour un joueur hors ligne)
const ONLINE = new Map();    // uid → Set(conn) (connexions vérifiées)
const UID_RE = /^[A-Za-z0-9_-]{4,64}$/, CODE_RE = /^[A-Z0-9]{6}$/;
let dirty = false;
const hashKey = k => crypto.createHash('sha256').update(String(k)).digest('hex');
function loadData(){
  try {
    const j = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    for(const [u, h] of j.keys || []) KEYS.set(u, h);
    for(const [u, p] of j.profiles || []){ PROFILES.set(u, p); if(p && p.d && p.d.code && !CODES.has(p.d.code)) CODES.set(p.d.code, u); }
    for(const [u, l] of j.mail || []) MAIL.set(u, l);
    console.log(`Joueurs chargés : ${PROFILES.size} profils, ${MAIL.size} boîtes aux lettres`);
  } catch(e){ /* pas encore de fichier */ }
}
function saveData(){
  if(!dirty) return; dirty = false;
  const json = JSON.stringify({keys: [...KEYS], profiles: [...PROFILES], mail: [...MAIL]});
  fs.writeFile(DATA_FILE + '.tmp', json, e => { if(e) return console.error('Sauvegarde impossible :', e.message); fs.rename(DATA_FILE + '.tmp', DATA_FILE, () => {}); });
}
loadData();
setInterval(saveData, 15000);
function cleanProfile(d){
  if(!d || typeof d !== 'object' || Array.isArray(d)) return null;
  let s; try { s = JSON.stringify(d); } catch(e){ return null; }
  if(s.length > 16000) return null;
  const o = JSON.parse(s);
  o.code = typeof o.code === 'string' && CODE_RE.test(o.code) ? o.code : null;
  o.name = String(o.name || 'Joueur').slice(0, 16);
  o.pts = Math.max(0, Math.min(99999, o.pts | 0));
  return o;
}
function pubOf(uid){ const p = PROFILES.get(uid); if(!p || !p.d) return null; return Object.assign({}, p.d, {seen: ONLINE.has(uid) ? Date.now() : p.seen}); }
function deliver(uid, msg){ const set = ONLINE.get(uid); if(!set || !set.size) return false; const s = JSON.stringify(msg); for(const c of set) send(c, s); return true; }
function goOnline(conn){ let s = ONLINE.get(conn.uid); if(!s){ s = new Set(); ONLINE.set(conn.uid, s); } s.add(conn); }
function goOffline(conn){
  const s = ONLINE.get(conn.uid); if(!s) return; s.delete(conn);
  if(!s.size){ ONLINE.delete(conn.uid); const p = PROFILES.get(conn.uid); if(p){ p.seen = Date.now(); dirty = true; } }
}
// vérifie la clé secrète ; le tout premier passage enregistre la clé pour cet identifiant
function verify(conn, key){
  if(typeof key !== 'string' || key.length < 16 || key.length > 128) return false;
  const h = hashKey(key), known = KEYS.get(conn.uid);
  if(!known){ KEYS.set(conn.uid, h); dirty = true; return true; }
  return known === h;
}
// messages « joueurs » (hors salons) ; renvoie true s'il a été traité
function onPlayerMessage(conn, m){
  switch(m.t){
    case 'prof': {
      if(!conn.verified) return true;
      const d = cleanProfile(m.d); if(!d) return true;
      if(d.code){ const owner = CODES.get(d.code); if(owner && owner !== conn.uid){ send(conn, {t: 'code_taken'}); d.code = null; } }
      const old = PROFILES.get(conn.uid);
      if(old && old.d && old.d.code && old.d.code !== d.code && CODES.get(old.d.code) === conn.uid){
        if(d.code) CODES.delete(old.d.code); else d.code = old.d.code; // on garde l'ancien code tant que le nouveau n'est pas libre
      }
      if(d.code) CODES.set(d.code, conn.uid);
      PROFILES.set(conn.uid, {d, seen: Date.now()}); dirty = true;
      return true;
    }
    case 'find': {
      const code = String(m.code || '').toUpperCase();
      const uid = CODE_RE.test(code) ? CODES.get(code) || null : null;
      send(conn, {t: 'res', rid: m.rid, uid, d: uid ? pubOf(uid) : null});
      return true;
    }
    case 'profs': {
      const list = Array.isArray(m.uids) ? [...new Set(m.uids.filter(u => typeof u === 'string' && UID_RE.test(u)))].slice(0, 150) : [];
      send(conn, {t: 'res', rid: m.rid, list: list.map(u => ({uid: u, d: pubOf(u), on: ONLINE.has(u)}))});
      return true;
    }
    case 'top': {
      const all = [...PROFILES].filter(([, p]) => p && p.d && p.d.stats && (p.d.stats.g | 0) > 0).sort((a, b) => (b[1].d.pts | 0) - (a[1].d.pts | 0));
      const i = all.findIndex(([u]) => u === conn.uid);
      send(conn, {t: 'res', rid: m.rid, rows: all.slice(0, 50).map(([u]) => ({uid: u, d: pubOf(u)})), myPos: i >= 0 ? i + 1 : null});
      return true;
    }
    case 'seed': {
      // classement gardé par un joueur : après un redémarrage (fichier effacé sur l'offre gratuite), le serveur
      // retrouve ainsi les joueurs absents. On n'ajoute que des joueurs inconnus ; leur vrai profil remplace
      // celui-ci dès qu'ils se reconnectent. Une seule fois par connexion.
      if(!conn.verified || conn.seeded || !Array.isArray(m.rows)) return true;
      conn.seeded = true;
      for(const r of m.rows.slice(0, 50)){
        if(!r || typeof r.uid !== 'string' || !UID_RE.test(r.uid) || PROFILES.has(r.uid)) continue;
        const d = cleanProfile(r.d); if(!d || !d.stats || (d.stats.g | 0) <= 0) continue;
        if(d.code && CODES.has(d.code)) d.code = null;
        if(d.code) CODES.set(d.code, r.uid);
        PROFILES.set(r.uid, {d, seen: Math.min(Date.now(), +d.seen || 0), seed: true}); dirty = true;
      }
      return true;
    }
    case 'fr': {
      if(!conn.verified) return true;
      const to = m.to;
      if(typeof to !== 'string' || !UID_RE.test(to) || to === conn.uid || !['req', 'ok', 'no', 'del'].includes(m.kind)) return true;
      const msg = {from: conn.uid, kind: m.kind, at: Date.now()};
      if(!deliver(to, Object.assign({t: 'fr', d: pubOf(conn.uid)}, msg))){
        // hors ligne : on garde le message (un seul par expéditeur, le plus récent)
        const box = (MAIL.get(to) || []).filter(x => x.from !== conn.uid); box.push(msg);
        MAIL.set(to, box.slice(-80)); dirty = true;
      }
      return true;
    }
    case 'mail': {
      if(!conn.verified) return true;
      const box = MAIL.get(conn.uid);
      if(box){ MAIL.delete(conn.uid); dirty = true; for(const x of box) send(conn, Object.assign({t: 'fr', d: pubOf(x.from)}, x)); }
      return true;
    }
  }
  return false;
}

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
    if(typeof m.uid === 'string' && UID_RE.test(m.uid)){
      conn.uid = m.uid;
      if(m.key !== undefined){
        // nouveaux clients : la clé secrète doit correspondre, sinon on refuse cette identité
        if(verify(conn, m.key)){ conn.verified = true; goOnline(conn); }
        else { conn.uid = 'anon-' + crypto.randomBytes(6).toString('hex'); send(conn, {t: 'id_err'}); }
      }
    }
    // reprise après une coupure : même identifiant de connexion, mêmes salons, même présence
    const g = typeof m.resume === 'string' ? ghosts.get(m.resume) : null;
    if(g && g.uid === conn.uid){
      clearTimeout(g.timer); ghosts.delete(m.resume);
      conn.peer = m.resume; conn.rooms = g.rooms;
      for(const name of g.rooms){ const r = rooms.get(name); const mem = r && r.get(conn.peer); if(mem) mem.conn = conn; else conn.rooms.delete(name); }
      send(conn, {t: 'welcome', peer: conn.peer, resumed: true});
      // courrier arrivé pendant la coupure
      if(conn.verified) onPlayerMessage(conn, {t: 'mail'});
      return;
    }
    return send(conn, {t: 'welcome', peer: conn.peer, resumed: false});
  }
  if(!conn.helloDone) return;
  if(onPlayerMessage(conn, m)) return;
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
    return res.end(JSON.stringify({ok: true, players: conns.size, rooms: rooms.size, profiles: PROFILES.size}));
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
    if(conn.verified) goOffline(conn);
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
// arrêt propre (redéploiement Render) : on écrit les données avant de partir
for(const sig of ['SIGTERM', 'SIGINT']) process.on(sig, () => {
  dirty = true;
  try { fs.writeFileSync(DATA_FILE, JSON.stringify({keys: [...KEYS], profiles: [...PROFILES], mail: [...MAIL]})); } catch(e){}
  process.exit(0);
});
