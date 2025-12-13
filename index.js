import express from "express";
import cors from "cors";
import { createServer } from "http";
import { Server } from "socket.io";
import bcrypt from "bcryptjs";

const app = express();
app.use(cors());
app.get("/health", (_, res) => res.json({ ok: true }));

const httpServer = createServer(app);
const io = new Server(httpServer, {
  cors: { origin: true, credentials: true },
});

const PORT = process.env.PORT || 5176;

// ===== In-memory DB =====
/**
 * rooms: Map<roomId, room>
 * room = {
 *   id, title, maxPlayers, passwordHash|null,
 *   players: [{ id, name, score, dice, connected }],
 *   state: "lobby"|"rolling"|"playing"|"ended",
 *   turnIndex: number,
 *   phase: "pick1"|"pick2"|"resolving",
 *   picks: number[],
 *   gridSize: number,
 *   deck: [{ pairId, url }], // length = gridSize*gridSize
 *   matched: Set<number>
 * }
 */
const rooms = new Map();

function roomSummary(room) {
  return {
    id: room.id,
    title: room.title,
    maxPlayers: room.maxPlayers,
    playerCount: room.players.length,
    hasPassword: !!room.passwordHash,
    state: room.state,
  };
}

function broadcastLobby() {
  const list = [...rooms.values()].map(roomSummary);
  io.emit("lobby:list", list);
}

function getPlayer(room, socketId) {
  return room.players.find((p) => p.id === socketId);
}

function currentPlayer(room) {
  return room.players[room.turnIndex] || null;
}

function isFull(room) {
  return room.players.length >= room.maxPlayers;
}

function safePlayers(room) {
  return room.players.map((p) => ({
    id: p.id,
    name: p.name,
    attempts: p.attempts ?? 0,
    score: p.score,
    dice: p.dice ?? null,
    connected: p.connected,
  }));
}

function makeDeck({ gridSize, imageUrls }) {
  const totalCards = gridSize * gridSize;
  const pairs = totalCards / 2;
  const urls = imageUrls.slice(0, pairs);

  const deck = [];
  for (let pairId = 0; pairId < pairs; pairId++) {
    const url = urls[pairId];
    deck.push({ pairId, url });
    deck.push({ pairId, url });
  }
  for (let i = deck.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [deck[i], deck[j]] = [deck[j], deck[i]];
  }
  return deck;
}

function maskedState(room) {
  return {
    id: room.id,
    title: room.title,
    maxPlayers: room.maxPlayers,
    state: room.state,
    gridSize: room.gridSize,
    players: safePlayers(room),
    turnIndex: room.turnIndex,
    phase: room.phase,
    matchedPairs: [...room.matched],
    totalPairs: (room.gridSize * room.gridSize) / 2,
    readyCount: room.readySet?.size ?? 0,
  };
}

function resetToLobby(room) {
  room.state = "lobby";
  room.phase = "lobby";
  room.turnIndex = 0;
  room.picks = [];
  room.matched = new Set();
  room.rematchReadyIds = new Set();
  for (const p of room.players) p.dice = null;
}

// ===== Socket.IO =====
function handlePlayerLeft(roomId, leaverId, leaverName = "누군가") {
  const room = rooms.get(roomId);
  if (!room) return;

  room.readySet?.delete(leaverId);
  room.rematchReadyIds?.delete(leaverId);
  room.rematchReady?.delete?.(leaverId);
  room.players = room.players.filter((p) => p.id !== leaverId);

  if (room.players.length === 0) {
    rooms.delete(roomId);
    broadcastLobby();
    return;
  }
  resetToLobby(room);

  room.turnIndex = Math.min(room.turnIndex, room.players.length - 1);

  io.to(roomId).emit("room:update", maskedState(room));
  broadcastLobby();
}

io.on("connection", (socket) => {
  socket.emit("lobby:list", [...rooms.values()].map(roomSummary));

  socket.on("lobby:create", async (payload, ack) => {
    try {
      const title = String(payload?.title || "").trim();
      const name = String(payload?.name || "").trim();
      const maxPlayers = Number(payload?.maxPlayers || 4);
      const password = String(payload?.password || "");
      const gridSize = Number(payload?.gridSize || 4);
      const imageUrls = Array.isArray(payload?.imageUrls)
        ? payload.imageUrls
        : [];

      if (!title || !name)
        return ack?.({ ok: false, error: "Missing title/name" });
      if (![2, 4, 6, 8, 10].includes(gridSize))
        return ack?.({ ok: false, error: "Invalid grid" });
      if (maxPlayers < 1 || maxPlayers > 4)
        return ack?.({ ok: false, error: "maxPlayers must be 2-4" });
      if (imageUrls.length < (gridSize * gridSize) / 2) {
        return ack?.({ ok: false, error: "Not enough images for grid" });
      }

      const id = crypto.randomUUID?.() ?? String(Math.random()).slice(2);
      const passwordHash = password ? await bcrypt.hash(password, 10) : null;
      const room = {
        id,
        title,
        maxPlayers,
        passwordHash,
        players: [],
        state: "lobby",
        turnIndex: 0,
        phase: "pick1",
        picks: [],
        gridSize,
        deck: [],
        matched: new Set(),
        imageUrls,
        readySet: new Set(),
        rematchReady: new Set(),
        rematchReadyIds: new Set(),
      };

      rooms.set(id, room);

      room.players.push({
        id: socket.id,
        name,
        score: 0,
        attempts: 0,
        dice: null,
        connected: true,
      });
      socket.join(id);

      broadcastLobby();
      io.to(id).emit("room:update", maskedState(room));
      ack?.({ ok: true, roomId: id });
    } catch (e) {
      ack?.({ ok: false, error: "Create failed" });
    }
  });

  socket.on("lobby:join", async (payload, ack) => {
    try {
      const roomId = String(payload?.roomId || "");
      const name = String(payload?.name || "").trim();
      const password = String(payload?.password || "");

      const room = rooms.get(roomId);
      if (!room) return ack?.({ ok: false, error: "Room not found" });
      if (!name) return ack?.({ ok: false, error: "Missing name" });
      if (isFull(room)) return ack?.({ ok: false, error: "Room full" });

      if (room.passwordHash) {
        const ok = await bcrypt.compare(password, room.passwordHash);
        if (!ok) return ack?.({ ok: false, error: "Wrong password" });
      }

      room.players.push({
        id: socket.id,
        name,
        score: 0,
        dice: null,
        connected: true,
      });
      socket.join(roomId);

      broadcastLobby();
      io.to(roomId).emit("room:update", maskedState(room));
      ack?.({ ok: true });
    } catch (e) {
      ack?.({ ok: false, error: "Join failed" });
    }
  });

  socket.on("room:leave", (payload) => {
    const roomId = String(payload?.roomId || "");
    const room = rooms.get(roomId);
    if (!room) return;

    const leaver = room.players.find((p) => p.id === socket.id);
    const leaverName = leaver?.name || "누군가";

    socket.leave(roomId);

    handlePlayerLeft(roomId, socket.id, leaverName);
  });

  socket.on("game:start", (payload, ack) => {
    const roomId = String(payload?.roomId || "");
    const room = rooms.get(roomId);
    if (!room) return ack?.({ ok: false, error: "Room not found" });
    if (room.state !== "lobby")
      return ack?.({ ok: false, error: "Not in lobby" });
    if (room.maxPlayers === 1) {
      if (room.players.length < 1)
        return ack?.({ ok: false, error: "Need 1+ players" });
    } else {
      if (room.players.length < 2)
        return ack?.({ ok: false, error: "Need 2+ players" });
    }
    if (!room.readySet) room.readySet = new Set();
    if (room.readySet.has(socket.id)) room.readySet.delete(socket.id);
    else room.readySet.add(socket.id);

    io.to(roomId).emit("room:update", maskedState(room));

    const allReady = room.players.every((p) => room.readySet.has(p.id));
    if (!allReady) return ack?.({ ok: true });

    if (allReady) {
      if (room.maxPlayers === 1) {
        room.players.forEach((p) => {
          p.score = 0;
          p.attempts = 0;
          p.dice = null;
        });

        room.deck = makeDeck({
          gridSize: room.gridSize,
          imageUrls: room.imageUrls,
        });
        room.state = "playing";
        room.turnIndex = 0;
        room.phase = "pick1";
        room.picks = [];
        room.matched = new Set();
        room.readySet = new Set();

        io.to(roomId).emit("room:update", maskedState(room));
        io.to(roomId).emit("game:started", {
          state: maskedState(room),
          order: [],
        });
        return ack?.({ ok: true });
      }

      room.state = "rolling";
      room.turnIndex = 0;
      room.phase = "pick1";
      room.picks = [];
      room.matched = new Set();
      room.players.forEach((p) => {
        p.score = 0;
        p.attempts = 0;
        p.dice = null;
      });
      room.readySet = new Set();

      io.to(roomId).emit("room:update", maskedState(room));
      io.to(roomId).emit("game:rolling", { players: safePlayers(room) });
    }

    ack?.({ ok: true });
  });

  socket.on("game:roll", (payload, ack) => {
    const roomId = String(payload?.roomId || "");
    const room = rooms.get(roomId);
    if (!room) return ack?.({ ok: false, error: "Room not found" });
    if (room.state !== "rolling")
      return ack?.({ ok: false, error: "Not rolling" });

    const player = getPlayer(room, socket.id);
    if (!player) return ack?.({ ok: false, error: "Not in room" });
    if (player.dice != null)
      return ack?.({ ok: false, error: "Already rolled" });

    player.dice = 1 + Math.floor(Math.random() * 6);

    io.to(roomId).emit("game:diceUpdate", { players: safePlayers(room) });
    io.to(roomId).emit("room:update", maskedState(room));

    const allRolled = room.players.every((p) => p.dice != null);
    if (!allRolled) return ack?.({ ok: true });

    const diceToPlayers = new Map();
    for (const p of room.players) {
      const d = p.dice;
      if (!diceToPlayers.has(d)) diceToPlayers.set(d, []);
      diceToPlayers.get(d).push(p);
    }

    const tiedGroups = [];
    for (const [d, ps] of diceToPlayers.entries()) {
      if (ps.length > 1) tiedGroups.push({ dice: d, players: ps });
    }

    if (tiedGroups.length > 0) {
      const tiedIds = tiedGroups.flatMap((g) => g.players.map((p) => p.id));
      const tiedDiceValues = tiedGroups.map((g) => g.dice);

      io.to(roomId).emit("game:tie", {
        tiedIds,
        tiedDiceValues,
        players: safePlayers(room),
      });

      setTimeout(() => {
        if (room.state !== "rolling") return;

        for (const p of room.players) {
          if (tiedIds.includes(p.id)) p.dice = null;
        }

        io.to(roomId).emit("game:diceUpdate", { players: safePlayers(room) });
        io.to(roomId).emit("room:update", maskedState(room));
      }, 900);

      return ack?.({ ok: true, tie: true });
    }

    room.players.sort((a, b) => a.dice - b.dice);
    room.deck = makeDeck({
      gridSize: room.gridSize,
      imageUrls: room.imageUrls,
    });
    room.state = "playing";
    room.turnIndex = 0;
    room.phase = "pick1";
    room.picks = [];
    room.matched = new Set();

    io.to(roomId).emit("game:started", {
      state: maskedState(room),
      order: safePlayers(room).map((p) => ({
        id: p.id,
        name: p.name,
        dice: p.dice,
      })),
    });

    return ack?.({ ok: true });
  });

  socket.on("game:flip", (payload, ack) => {
    const roomId = String(payload?.roomId || "");
    const index = Number(payload?.index);

    const room = rooms.get(roomId);
    if (!room) return ack?.({ ok: false, error: "Room not found" });
    if (room.state !== "playing")
      return ack?.({ ok: false, error: "Not playing" });

    const cur = currentPlayer(room);
    if (!cur || cur.id !== socket.id)
      return ack?.({ ok: false, error: "Not your turn" });
    if (!Number.isInteger(index) || index < 0 || index >= room.deck.length) {
      return ack?.({ ok: false, error: "Bad index" });
    }
    if (room.phase === "resolving")
      return ack?.({ ok: false, error: "Resolving" });

    const card = room.deck[index];
    if (room.matched.has(card.pairId))
      return ack?.({ ok: false, error: "Already matched" });
    if (room.picks.includes(index))
      return ack?.({ ok: false, error: "Already picked" });

    room.picks.push(index);
    room.phase = room.picks.length === 1 ? "pick1" : "pick2";

    io.to(roomId).emit("game:reveal", { index, url: card.url });

    if (room.picks.length === 2) {
      room.phase = "resolving";
      cur.attempts = (cur.attempts ?? 0) + 1;
      io.to(roomId).emit("room:update", maskedState(room));

      const [aIdx, bIdx] = room.picks;
      const a = room.deck[aIdx];
      const b = room.deck[bIdx];

      if (a.pairId === b.pairId) {
        room.matched.add(a.pairId);
        cur.score += 1;

        io.to(roomId).emit("game:match", {
          indices: [aIdx, bIdx],
          playerId: cur.id,
          scores: safePlayers(room).map((p) => ({
            id: p.id,
            name: p.name,
            score: p.score,
          })),
          turnIndex: room.turnIndex,
        });

        room.picks = [];
        room.phase = "pick1";

        const totalPairs = (room.gridSize * room.gridSize) / 2;
        if (room.matched.size === totalPairs) {
          room.state = "ended";
          const leaderboard = [...room.players]
            .sort((x, y) => y.score - x.score)
            .map((p) => ({
              id: p.id,
              name: p.name,
              score: p.score ?? 0,
              attempts: p.attempts ?? 0,
            }));

          io.to(roomId).emit("game:ended", { leaderboard });
          broadcastLobby();
        }
      } else {
        setTimeout(() => {
          io.to(roomId).emit("game:hide", { indices: [aIdx, bIdx] });

          room.picks = [];
          room.turnIndex = (room.turnIndex + 1) % room.players.length;
          room.phase = "pick1";

          io.to(roomId).emit("game:turn", {
            turnIndex: room.turnIndex,
            player: safePlayers(room)[room.turnIndex],
          });
        }, 900);
      }
    }

    ack?.({ ok: true });
  });

  socket.on("disconnect", () => {
    for (const [roomId, room] of rooms.entries()) {
      const leaver = room.players.find((p) => p.id === socket.id);
      if (!leaver) continue;

      const leaverName = leaver.name || "누군가";

      handlePlayerLeft(roomId, socket.id, leaverName);
    }
  });

  socket.on("game:rematchReady", (payload, ack) => {
    const roomId = String(payload?.roomId || "");
    const room = rooms.get(roomId);
    if (!room) return ack?.({ ok: false, error: "Room not found" });

    if (room.state !== "ended") return ack?.({ ok: false, error: "Not ended" });

    const player = getPlayer(room, socket.id);
    if (!player) return ack?.({ ok: false, error: "Not in room" });

    room.rematchReady ??= new Set();
    room.rematchReady.add(player.id);

    io.to(roomId).emit("game:rematchUpdate", {
      readyIds: Array.from(room.rematchReady),
      total: room.players.length,
    });

    const allReady = room.players.every((p) => room.rematchReady.has(p.id));
    if (!allReady) return ack?.({ ok: true, ready: true });

    room.rematchReady.clear();

    for (const p of room.players) {
      p.score = 0;
      p.attempts = 0;
      p.dice = null;
    }
    room.picks = [];
    room.matched = new Set();

    if (room.maxPlayers === 1 || room.players.length === 1) {
      room.deck = makeDeck({
        gridSize: room.gridSize,
        imageUrls: room.imageUrls,
      });
      room.state = "playing";
      room.turnIndex = 0;
      room.phase = "pick1";

      io.to(roomId).emit("game:started", {
        state: maskedState(room),
        order: safePlayers(room).map((p) => ({
          id: p.id,
          name: p.name,
          dice: p.dice,
        })),
      });
      return ack?.({ ok: true, started: true });
    }

    room.state = "rolling";
    io.to(roomId).emit("game:rolling", { players: safePlayers(room) });
    io.to(roomId).emit("room:update", maskedState(room));

    return ack?.({ ok: true, started: true });
  });

  socket.on("game:rematch", (payload, ack) => {
    const roomId = String(payload?.roomId || "");
    const room = rooms.get(roomId);
    if (!room) return ack?.({ ok: false, error: "Room not found" });

    if (room.state !== "ended") return ack?.({ ok: false, error: "Not ended" });

    const needed = room.maxPlayers === 1 ? 1 : 2;

    if (room.players.length < needed) {
      resetToLobby(room);
      io.to(roomId).emit("game:rematch:needMore", { needed });
      io.to(roomId).emit("room:update", maskedState(room));
      broadcastLobby();
      return ack?.({ ok: true, needMore: true });
    }

    if (!room.rematchReadyIds) room.rematchReadyIds = new Set();
    room.rematchReadyIds.add(socket.id);

    const readyCount = room.rematchReadyIds.size;
    io.to(roomId).emit("game:rematch:update", {
      readyCount,
      needed: room.players.length,
      readyIds: [...room.rematchReadyIds],
    });

    const allReady = room.players.every((p) => room.rematchReadyIds.has(p.id));
    if (!allReady) return ack?.({ ok: true });

    room.rematchReadyIds = new Set();

    if (room.maxPlayers === 1) {
      room.deck = makeDeck({
        gridSize: room.gridSize,
        imageUrls: room.imageUrls,
      });
      room.state = "playing";
      room.turnIndex = 0;
      room.phase = "pick1";
      room.picks = [];
      room.matched = new Set();
      for (const p of room.players) {
        p.score = 0;
        p.attempts = 0;
        p.dice = null;
      }
      io.to(roomId).emit("game:started", { state: maskedState(room) });
      return ack?.({ ok: true, started: true });
    } else {
      room.state = "rolling";
      for (const p of room.players) {
        p.score = 0;
        p.attempts = 0;
        p.dice = null;
      }
      io.to(roomId).emit("game:rolling", { players: safePlayers(room) });
      io.to(roomId).emit("room:update", maskedState(room));
      broadcastLobby();
      return ack?.({ ok: true, rolling: true });
    }
  });
});

httpServer.listen(PORT, () => {
  console.log(`Server listening on port ${PORT}`);
});
