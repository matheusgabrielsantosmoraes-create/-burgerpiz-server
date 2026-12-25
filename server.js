const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 12;
const INSTANCE_ID = crypto.randomUUID().slice(0, 8);

const server = http.createServer((req, res) => {
res.writeHead(200, { "Content-Type": "text/plain" });
res.end("BURGERPIZ Multiplayer Online!");
});

const wss = new WebSocket.Server({ server });
const rooms = new Map();

function log(event, details = {}) {
console.log(JSON.stringify({
time: new Date().toISOString(),
instance: INSTANCE_ID,
event,
...details
}));
}

function send(ws, data) {
if (ws.readyState === WebSocket.OPEN) {
ws.send(JSON.stringify(data));
}
}

function broadcast(room, data) {
room.players.forEach((player) => send(player, data));
}

function leaveRoom(ws) {
if (!ws.roomCode) return;

const code = ws.roomCode;
const room = rooms.get(code);

if (!room) {
ws.roomCode = null;
return;
}

room.players = room.players.filter((p) => p !== ws);

log("player_left", {
code,
playerId: ws.id,
count: room.players.length
});

if (room.players.length === 0) {
rooms.delete(code);
log("room_deleted", { code });
} else {
if (room.leader === ws.id) {
room.leader = room.players[0].id;
}

broadcast(room, {
  type: "players",
  count: room.players.length,
  leader: room.leader
});

}

ws.roomCode = null;
}

wss.on("connection", (ws) => {
ws.id = crypto.randomUUID();
ws.roomCode = null;

log("connected", { playerId: ws.id });
send(ws, { type: "connected", id: ws.id });

ws.on("message", (message) => {
let data;

try {
  data = JSON.parse(message.toString());
} catch {
  return send(ws, { type: "error", message: "Mensagem inválida" });
}

if (data.type === "create_room") {
  leaveRoom(ws);

  let code;
  do {
    code = crypto.randomBytes(3).toString("hex").slice(0, 4).toUpperCase();
  } while (rooms.has(code));

  const room = {
    code,
    leader: ws.id,
    players: [ws],
    started: false
  };

  rooms.set(code, room);
  ws.roomCode = code;

  log("room_created", {
    code,
    playerId: ws.id,
    count: 1,
    totalRooms: rooms.size
  });

  send(ws, {
    type: "room_created",
    code,
    leader: ws.id,
    count: 1,
    maxPlayers: MAX_PLAYERS
  });
}

if (data.type === "join_room") {
  const code = String(data.code || "").trim().toUpperCase();
  const room = rooms.get(code);

  log("join_attempt", {
    code,
    playerId: ws.id,
    found: Boolean(room),
    totalRooms: rooms.size
  });

  if (!room) {
    return send(ws, { type: "error", message: "Sala não encontrada" });
  }

  if (room.started) {
    return send(ws, { type: "error", message: "Partida já começou" });
  }

  if (room.players.length >= MAX_PLAYERS) {
    return send(ws, { type: "error", message: "Sala cheia (12 jogadores)" });
  }

  leaveRoom(ws);

  room.players.push(ws);
  ws.roomCode = code;

  log("player_joined", {
    code,
    playerId: ws.id,
    count: room.players.length
  });

  broadcast(room, {
    type: "players",
    count: room.players.length,
    leader: room.leader
  });

  send(ws, { type: "joined_room", code, leader: room.leader });
}

if (data.type === "start_game") {
  const room = rooms.get(ws.roomCode);

  if (!room || room.leader !== ws.id) {
    return send(ws, { type: "error", message: "Só o líder pode iniciar" });
  }

  room.started = true;
  broadcast(room, { type: "game_started" });
  log("game_started", { code: room.code });
}

if (data.type === "sync") {
  const room = rooms.get(ws.roomCode);
  if (!room || !room.started) return;

  room.players.forEach((player) => {
    if (player !== ws) {
      send(player, {
        type: "sync",
        playerId: ws.id,
        state: data.state
      });
    }
  });
}

// ── Chat de voz por proximidade: relay de sinalização WebRTC ──────────────
// Retransmite offer/answer/ICE SOMENTE dentro da sala do remetente e SOMENTE
// para o jogador alvo. Nunca vaza para outra sala.
if (data.type === "voice_signal") {
  const room = rooms.get(ws.roomCode);
  if (!room) return;

  if (typeof data.target !== "string") return;
  const dest = room.players.find((p) => p.id === data.target);
  if (!dest || dest === ws) return;

  if (!data.signal || typeof data.signal !== "object" || Array.isArray(data.signal)) return;
  if (!["offer", "answer", "ice", "bye"].includes(data.signal.kind)) return;

  let serialized;
  try {
    serialized = JSON.stringify(data.signal);
  } catch {
    return;
  }
  if (serialized.length > 65536) return;

  send(dest, { type: "voice_signal", from: ws.id, signal: data.signal });
}

});

ws.on("close", () => {
log("disconnected", { playerId: ws.id });
leaveRoom(ws);
});

ws.on("error", (error) => {
log("socket_error", {
playerId: ws.id,
message: error.message
});
});
});

server.listen(PORT, () => {
log("server_started", { port: PORT });
});
