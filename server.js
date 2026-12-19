"use strict";
/* ============================================================
   PUBG 전황 보드 서버 — 외부 패키지 없이 Node 내장 모듈만 사용
   실행: node server.js   (포트: 환경변수 PORT, 기본 3000)
   - index.html 정적 서빙
   - WebSocket(RFC6455 최소 구현)으로 방 코드별 상태 동기화
   - 방 상태는 메모리에만 보관 (서버 재시작 시 초기화)
   ============================================================ */
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const INDEX = path.join(__dirname, "index.html");
const MAX_MSG = 1024 * 1024; // 1MB

/* 방: code -> { state: object|null, clients: Set<socket> } */
const rooms = new Map();
function getRoom(code) {
  if (!rooms.has(code)) rooms.set(code, { state: null, clients: new Set() });
  return rooms.get(code);
}

/* ---------- HTTP ---------- */
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://localhost");
  if (url.pathname === "/" || url.pathname === "/index.html") {
    fs.readFile(INDEX, (err, data) => {
      if (err) { res.writeHead(500); res.end("index.html not found"); return; }
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8",
                           "Cache-Control": "no-cache" });
      res.end(data);
    });
  } else if (url.pathname === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
  } else {
    res.writeHead(404); res.end("not found");
  }
});

/* ---------- WebSocket (RFC6455 최소 구현) ---------- */
const GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

function encodeFrame(text) {
  const payload = Buffer.from(text, "utf8");
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.from([0x81, len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x81; header[1] = 126; header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x81; header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}
function encodeControl(opcode, payload) {
  return Buffer.concat([Buffer.from([0x80 | opcode, payload.length]), payload]);
}
function send(socket, obj) {
  if (socket.destroyed) return;
  try { socket.write(encodeFrame(JSON.stringify(obj))); } catch (e) {}
}
function broadcastPresence(room) {
  const msg = { type: "presence", count: room.clients.size };
  room.clients.forEach((c) => send(c, msg));
}

server.on("upgrade", (req, socket) => {
  const url = new URL(req.url, "http://localhost");
  if (url.pathname !== "/ws") { socket.destroy(); return; }
  const key = req.headers["sec-websocket-key"];
  if (!key) { socket.destroy(); return; }
  const accept = crypto.createHash("sha1").update(key + GUID).digest("base64");
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\n" +
    "Upgrade: websocket\r\nConnection: Upgrade\r\n" +
    "Sec-WebSocket-Accept: " + accept + "\r\n\r\n"
  );
  socket.setNoDelay(true);

  const code = (url.searchParams.get("room") || "DEFAULT")
    .toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 8) || "DEFAULT";
  const room = getRoom(code);
  room.clients.add(socket);

  if (room.state) send(socket, { type: "state", state: room.state });
  else send(socket, { type: "empty" });
  broadcastPresence(room);

  let buf = Buffer.alloc(0);
  let fragments = [];

  function handleMessage(text) {
    let msg;
    try { msg = JSON.parse(text); } catch (e) { return; }
    if (msg && msg.type === "set" && msg.state && typeof msg.state === "object") {
      room.state = msg.state;
      room.clients.forEach((c) => {
        if (c !== socket) send(c, { type: "state", state: room.state });
      });
    }
  }

  socket.on("data", (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    while (true) {
      if (buf.length < 2) return;
      const fin = (buf[0] & 0x80) !== 0;
      const opcode = buf[0] & 0x0f;
      const masked = (buf[1] & 0x80) !== 0;
      let len = buf[1] & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (buf.length < offset + 2) return;
        len = buf.readUInt16BE(offset); offset += 2;
      } else if (len === 127) {
        if (buf.length < offset + 8) return;
        len = Number(buf.readBigUInt64BE(offset)); offset += 8;
      }
      if (len > MAX_MSG) { socket.destroy(); return; }
      let mask = null;
      if (masked) {
        if (buf.length < offset + 4) return;
        mask = buf.slice(offset, offset + 4); offset += 4;
      }
      if (buf.length < offset + len) return;
      let payload = buf.slice(offset, offset + len);
      buf = buf.slice(offset + len);
      if (mask) {
        payload = Buffer.from(payload);
        for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
      }
      if (opcode === 0x8) {           // close
        try { socket.write(encodeControl(0x8, Buffer.alloc(0))); } catch (e) {}
        socket.end(); return;
      } else if (opcode === 0x9) {    // ping -> pong
        try { socket.write(encodeControl(0xA, payload)); } catch (e) {}
      } else if (opcode === 0x1 || opcode === 0x0) {  // text / continuation
        fragments.push(payload);
        if (fin) {
          handleMessage(Buffer.concat(fragments).toString("utf8"));
          fragments = [];
        }
      }
    }
  });

  function cleanup() {
    if (room.clients.delete(socket)) {
      broadcastPresence(room);
      if (room.clients.size === 0 && !room.state) rooms.delete(code);
    }
  }
  socket.on("close", cleanup);
  socket.on("error", cleanup);
});

server.listen(PORT, () => {
  console.log("PUBG 전황 보드 서버 실행 중: http://localhost:" + PORT);
  console.log("팀원에게 이 주소 + ?room=방코드 링크를 공유하세요.");
});
