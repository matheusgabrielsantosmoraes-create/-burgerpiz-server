
const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 12;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("BURGERPIZ Multiplayer Online!");
});

const wss = new WebSocket.Server({ server });
const rooms = new Map();

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(room, data) {
  room.players.forEach((player) => send(player, data));
}

function leaveRoom(ws) {
  const room = rooms.get(ws.roomCode);
  if (!room) return;

  room.players = room.players.filter((p) => p !== ws);

  if (room.players.length === 0) {
    rooms.delete(ws.roomCode);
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
        code = Math.random().toString(36)
          .substring(2, 6).toUpperCase();
      } while (rooms.has(code));

      const room = {
        code,
        leader: ws.id,
        players: [ws],
        started: false
      };

      rooms.set(code, room);
      ws.roomCode = code;

      send(ws, {
        type: "room_created",
        code,
        leader: ws.id,
        count: 1,
        maxPlayers: MAX_PLAYERS
      });
    }

    if (data.type === "join_room") {
      const code = String(data.code || "").toUpperCase();
      const room = rooms.get(code);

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
  });

  ws.on("close", () => leaveRoom(ws));
});

server.listen(PORT, () => {
  console.log("BURGERPIZ online na porta " + PORT);
});
