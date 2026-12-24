import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import os from 'os';
import path from 'path';
import type { IncomingMessage } from 'http';
import type { Duplex } from 'stream';
import { defineConfig, type Plugin, type ViteDevServer } from 'vite';
import { WebSocket, WebSocketServer } from 'ws';
import {
  computeClashTapDelta,
  isValidRoomCode,
  sanitizeClashInit,
  sanitizeConfig,
  sanitizeProfile,
  sanitizeSkillCastContext,
  sanitizeText,
  SlidingWindowRateLimiter,
  stripDangerousKeys,
  validateDamageEvent,
  validateSkillCast,
  validateStateSync,
  type SanitizedPvpConfig,
  type SanitizedPvpProfile,
} from './src/engine/pvpRelayValidator';

interface OpenWorldPeerSlot {
  ws: WebSocket;
  peerId: string;
  daoName: string;
  realmLabel: string;
  realmIndex: number;
  isImmortal: boolean;
  x: number;
  y: number;
  z: number;
  vx: number;
  vy: number;
  vz: number;
  yaw: number;
  hp: number;
  maxHp: number;
  isFlying: boolean;
  isMoving: boolean;
  isSprinting: boolean;
  isJumping: boolean;
  isMeditating: boolean;
  isMounted: boolean;
  phenomenonActive: boolean;
  pkEnabled: boolean;
  daoPath: string;
  flameCount: number;
  swordHex: number;
  updatedAt: number;
  lastSkillCastAt: Map<string, number>;
}

interface ServerClashSession {
  clashId: string;
  channel: 'OVERWORLD_GLOBAL' | string; // roomCode if Arena
  castIdA: string;
  castIdB: string;
  casterA: string;
  casterB: string;
  wsA: WebSocket;
  wsB: WebSocket;
  nameA: string;
  nameB: string;
  midpoint: [number, number, number];
  colorA: number;
  colorB: number;
  powerA: number;
  powerB: number;
  skillNameA: string;
  skillNameB: string;
  progress: number; // -1.0 (B wins) .. +1.0 (A wins)
  startedAt: number;
  durationMs: number;
  tapTimestampsA: number[];
  tapTimestampsB: number[];
}

interface PvpSlot {
  ws: WebSocket;
  peerId: string;
  role: 'host' | 'guest';
  profile: SanitizedPvpProfile;
  ready: boolean;
  lastState: { x: number; y: number; z: number; ts: number } | null;
  lastBlinkMs: number;
  lastSkillAt: Map<string, number>;
}

interface PvpRoomRecord {
  code: string;
  config: SanitizedPvpConfig;
  host: PvpSlot | null;
  guest: PvpSlot | null;
  inMatch: boolean;
  roundNumber: number;
  hostWins: number;
  guestWins: number;
  lastActivityAt: number;
}

const MAX_PAYLOAD_BYTES = 16 * 1024;
const MAX_ROOMS = 50;
const MAX_CONNECTIONS = 120;
const ROOM_IDLE_TTL_MS = 15 * 60 * 1000;
const HEARTBEAT_INTERVAL_MS = 20_000;

function getLanIpv4List(): string[] {
  const nets = os.networkInterfaces();
  const ips: string[] = [];
  for (const iface of Object.values(nets)) {
    if (!iface) continue;
    for (const addr of iface) {
      if (addr.family === 'IPv4' && !addr.internal) {
        ips.push(addr.address);
      }
    }
  }
  ips.sort((a, b) => {
    const score = (ip: string) =>
      ip.startsWith('192.168.') ? 0 : ip.startsWith('10.') ? 1 : ip.startsWith('172.') ? 2 : 3;
    return score(a) - score(b);
  });
  return ips;
}

function sendJson(ws: WebSocket | null | undefined, payload: Record<string, unknown>): void {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  try {
    ws.send(JSON.stringify(payload));
  } catch {
    // ignore closed socket race
  }
}

function createPvpLanRelayPlugin(): Plugin {
  const rooms = new Map<string, PvpRoomRecord>();
  const socketToMeta = new Map<WebSocket, { roomCode: string; role: 'host' | 'guest'; peerId: string }>();
  const worldPeers = new Map<WebSocket, OpenWorldPeerSlot>();
  const worldPeerById = new Map<string, OpenWorldPeerSlot>();
  const activeClashes = new Map<string, ServerClashSession>();
  const clashPairDedupe = new Map<string, number>(); // sorted pairKey -> timestamp
  const aliveSockets = new WeakMap<WebSocket, boolean>();
  const socketRateLimiter = new SlidingWindowRateLimiter(110, 1000, 6);
  const ipRateLimiter = new SlidingWindowRateLimiter(240, 1000, 10);

  const broadcastWorld = (senderWs: WebSocket | null, payload: Record<string, unknown>): void => {
    for (const [peerWs] of worldPeers.entries()) {
      if (peerWs === senderWs) continue;
      sendJson(peerWs, payload);
    }
  };

  const broadcastClashPayload = (session: ServerClashSession, payload: Record<string, unknown>): void => {
    if (session.channel === 'OVERWORLD_GLOBAL') {
      broadcastWorld(null, payload);
    } else {
      sendJson(session.wsA, payload);
      sendJson(session.wsB, payload);
    }
  };

  const abortClashesForPeer = (peerId: string, reason: string): void => {
    for (const [clashId, session] of activeClashes.entries()) {
      if (session.casterA === peerId || session.casterB === peerId) {
        activeClashes.delete(clashId);
        broadcastClashPayload(session, {
          type: 'CLASH_ABORT',
          clashId,
          reason,
        });
      }
    }
  };

  const serializePeer = (slot: OpenWorldPeerSlot) => ({
    peerId: slot.peerId,
    daoName: slot.daoName,
    realmLabel: slot.realmLabel,
    realmIndex: slot.realmIndex,
    isImmortal: slot.isImmortal,
    x: slot.x,
    y: slot.y,
    z: slot.z,
    vx: slot.vx,
    vy: slot.vy,
    vz: slot.vz,
    yaw: slot.yaw,
    hp: slot.hp,
    maxHp: slot.maxHp,
    isFlying: slot.isFlying,
    isMoving: slot.isMoving,
    isSprinting: slot.isSprinting,
    isJumping: slot.isJumping,
    isMeditating: slot.isMeditating,
    isMounted: slot.isMounted,
    phenomenonActive: slot.phenomenonActive,
    pkEnabled: slot.pkEnabled,
    daoPath: slot.daoPath,
    flameCount: slot.flameCount,
    swordHex: slot.swordHex,
  });

  const detachWorldPeer = (ws: WebSocket): void => {
    const slot = worldPeers.get(ws);
    if (!slot) return;
    worldPeers.delete(ws);
    worldPeerById.delete(slot.peerId);
    abortClashesForPeer(slot.peerId, 'Đối thủ đã rời Thế Giới Mở — Hủy Đấu Chiêu an toàn!');
    broadcastWorld(ws, {
      type: 'WORLD_PEER_LEFT',
      peerId: slot.peerId,
      onlineCount: worldPeers.size,
    });
  };

  const generateRoomCode = (): string | null => {
    for (let i = 0; i < 60; i++) {
      const code = String(1000 + Math.floor(Math.random() * 9000));
      if (!rooms.has(code)) return code;
    }
    return null;
  };

  const broadcastRoomState = (room: PvpRoomRecord): void => {
    room.lastActivityAt = Date.now();
    const payload = {
      type: 'ROOM_STATE',
      roomCode: room.code,
      config: room.config,
      inMatch: room.inMatch,
      roundNumber: room.roundNumber,
      hostWins: room.hostWins,
      guestWins: room.guestWins,
      host: room.host
        ? { peerId: room.host.peerId, profile: room.host.profile, ready: room.host.ready }
        : null,
      guest: room.guest
        ? { peerId: room.guest.peerId, profile: room.guest.profile, ready: room.guest.ready }
        : null,
    };
    sendJson(room.host?.ws, payload);
    sendJson(room.guest?.ws, payload);
  };

  const detachSocket = (ws: WebSocket): void => {
    const meta = socketToMeta.get(ws);
    if (!meta) return;
    socketToMeta.delete(ws);
    socketRateLimiter.delete(meta.peerId);
    abortClashesForPeer(meta.peerId, 'Đối thủ ngắt kết nối — Hủy Đấu Chiêu an toàn!');
    const room = rooms.get(meta.roomCode);
    if (!room) return;

    const wasInMatch = room.inMatch;
    if (meta.role === 'host' && room.host?.ws === ws) {
      room.host = null;
      if (room.guest) {
        room.host = room.guest;
        room.host.role = 'host';
        room.host.ready = false;
        room.guest = null;
        room.inMatch = false;
        const guestMeta = socketToMeta.get(room.host.ws);
        if (guestMeta) guestMeta.role = 'host';
        sendJson(room.host.ws, {
          type: 'OPPONENT_LEFT',
          wasInMatch,
          promotedToHost: true,
          message: 'Đối thủ đã rời phòng — ngươi trở thành Chủ Phòng.',
        });
        broadcastRoomState(room);
      } else {
        rooms.delete(room.code);
      }
    } else if (meta.role === 'guest' && room.guest?.ws === ws) {
      room.guest = null;
      room.inMatch = false;
      if (room.host) {
        room.host.ready = false;
        sendJson(room.host.ws, {
          type: 'OPPONENT_LEFT',
          wasInMatch,
          promotedToHost: false,
          message: 'Đối thủ đã rời khỏi Lôi Đài.',
        });
        broadcastRoomState(room);
      } else {
        rooms.delete(room.code);
      }
    }
  };

  const getMatchEffectiveMajor = (room: PvpRoomRecord, slot: PvpSlot): number => {
    if (room.config.mode === 'fair') return room.config.fairRealmIndex;
    return slot.profile.isImmortal ? 10 : slot.profile.realmIndex;
  };

  const attachRelay = (server: ViteDevServer): void => {
    // 1) Minimal LAN IP discovery endpoint (strict GET only, no hostname/OS/env disclosure)
    server.middlewares.use('/api/lan-info', (req, res) => {
      if (req.method && req.method !== 'GET') {
        res.statusCode = 405;
        res.end();
        return;
      }
      const ips = getLanIpv4List();
      const addr = server.httpServer?.address();
      const port = typeof addr === 'object' && addr && 'port' in addr ? addr.port : 3000;
      const primaryIp = ips[0] ?? 'localhost';
      res.setHeader('Content-Type', 'application/json');
      res.setHeader('Cache-Control', 'no-store');
      res.setHeader('X-Content-Type-Options', 'nosniff');
      res.end(
        JSON.stringify({
          ip: primaryIp,
          ips,
          port,
          url: `http://${primaryIp}:${port}`,
        }),
      );
    });

    // 2) Hardened WebSocket PvP relay on /ws-pvp
    const wss = new WebSocketServer({
      noServer: true,
      maxPayload: MAX_PAYLOAD_BYTES,
    });

    const handleUpgrade = (req: IncomingMessage, socket: Duplex, head: Buffer) => {
      const urlPath = (req.url ?? '').split('?')[0];
      if (urlPath !== '/ws-pvp') return;
      if (wss.clients.size >= MAX_CONNECTIONS) {
        socket.write('HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n');
        socket.destroy();
        return;
      }
      wss.handleUpgrade(req, socket, head, (ws) => {
        wss.emit('connection', ws, req);
      });
    };

    server.httpServer?.on('upgrade', handleUpgrade);

    // Heartbeat ping/pong + idle room eviction + rate limiter cleanup
    const maintenanceTimer = setInterval(() => {
      const now = Date.now();
      for (const ws of wss.clients) {
        if (aliveSockets.get(ws) === false) {
          detachSocket(ws);
          ws.terminate();
          continue;
        }
        aliveSockets.set(ws, false);
        try {
          ws.ping();
        } catch {
          detachSocket(ws);
          ws.terminate();
        }
      }
      for (const [code, room] of rooms.entries()) {
        if ((!room.host && !room.guest) || now - room.lastActivityAt > ROOM_IDLE_TTL_MS) {
          if (room.host) sendJson(room.host.ws, { type: 'ERROR', message: 'Phòng hết thời gian chờ.' });
          if (room.guest) sendJson(room.guest.ws, { type: 'ERROR', message: 'Phòng hết thời gian chờ.' });
          rooms.delete(code);
        }
      }
      socketRateLimiter.prune(now);
      ipRateLimiter.prune(now);
      for (const [pairKey, ts] of clashPairDedupe.entries()) {
        if (now - ts > 8000) clashPairDedupe.delete(pairKey);
      }
    }, HEARTBEAT_INTERVAL_MS);

    // Authoritative 20Hz Skill Clash sync & resolution tick (works for BOTH OVERWORLD_GLOBAL PK & 1v1 Arena!)
    const clashTickTimer = setInterval(() => {
      if (activeClashes.size === 0) return;
      const now = Date.now();
      for (const [clashId, session] of activeClashes.entries()) {
        const elapsed = now - session.startedAt;
        const timeLeftSec = Math.max(0, (session.durationMs - elapsed) / 1000);
        // Subtle passive drift from bounded realm power ratio (easily overcome by tapping!)
        const logDiff = Math.log10(Math.max(1, session.powerA) / Math.max(1, session.powerB));
        const passiveDrift = Math.max(-0.08, Math.min(0.08, logDiff * 0.045)) * 0.05;
        session.progress = Math.max(-1, Math.min(1, session.progress + passiveDrift));

        if (timeLeftSec <= 0 || Math.abs(session.progress) >= 1.0 || elapsed >= 5000) {
          activeClashes.delete(clashId);
          const aWon = session.progress >= 0;
          const winnerId = aWon ? session.casterA : session.casterB;
          const loserId = aWon ? session.casterB : session.casterA;
          const winnerSlot = worldPeerById.get(winnerId);
          const loserSlot = worldPeerById.get(loserId);
          const finalPoint: [number, number, number] = loserSlot
            ? [loserSlot.x, loserSlot.y + 1.4, loserSlot.z]
            : session.midpoint;
          broadcastClashPayload(session, {
            type: 'CLASH_RESOLVE',
            clashId,
            winnerId,
            loserId,
            winnerName: aWon ? session.nameA : session.nameB,
            loserName: aWon ? session.nameB : session.nameA,
            finalPoint,
            progress: session.progress,
            winnerColor: aWon ? session.colorA : session.colorB,
            loserColor: aWon ? session.colorB : session.colorA,
            winnerMajor: winnerSlot?.realmIndex ?? 0,
            powerScore: Math.round(Math.max(session.powerA, session.powerB) * 1.8),
          });
        } else {
          broadcastClashPayload(session, {
            type: 'CLASH_SYNC',
            clashId,
            progress: session.progress,
            timeLeftSec,
          });
        }
      }
    }, 50);

    server.httpServer?.on('close', () => {
      clearInterval(maintenanceTimer);
      clearInterval(clashTickTimer);
      wss.close();
    });

    wss.on('connection', (ws: WebSocket, req: IncomingMessage) => {
      const clientIp = req.socket?.remoteAddress ?? 'unknown';
      const peerId = `p_${Math.random().toString(36).slice(2, 10)}`;
      aliveSockets.set(ws, true);

      ws.on('pong', () => {
        aliveSockets.set(ws, true);
      });

      sendJson(ws, { type: 'WELCOME', peerId, channel: 'OVERWORLD_GLOBAL', onlineCount: worldPeers.size });

      ws.on('message', (raw) => {
        const nowMs = Date.now();
        const sockCheck = socketRateLimiter.check(peerId, nowMs);
        const ipCheck = ipRateLimiter.check(clientIp, nowMs);
        if (!sockCheck.allowed || !ipCheck.allowed) {
          if (sockCheck.shouldDisconnect || ipCheck.shouldDisconnect) {
            sendJson(ws, { type: 'ERROR', message: 'Ngắt kết nối do gửi gói tin quá tốc độ cho phép.' });
            ws.close(1008, 'Rate limit exceeded');
          }
          return;
        }

        const rawStr = typeof raw === 'string' ? raw : raw.toString('utf8');
        if (rawStr.length > MAX_PAYLOAD_BYTES) {
          ws.close(1009, 'Payload too large');
          return;
        }

        let parsedRaw: unknown;
        try {
          parsedRaw = JSON.parse(rawStr);
        } catch {
          return;
        }
        if (!parsedRaw || typeof parsedRaw !== 'object' || Array.isArray(parsedRaw)) return;

        const msg = stripDangerousKeys(parsedRaw as Record<string, unknown>);
        const type = typeof msg.type === 'string' ? msg.type : '';

        if (type === 'PING') {
          const clientT = Number.isFinite(Number(msg.t)) ? Number(msg.t) : nowMs;
          sendJson(ws, { type: 'PONG', t: clientT, serverTs: nowMs });
          return;
        }

        // === OPEN-WORLD GLOBAL CHANNEL (OVERWORLD_GLOBAL) SYNC & SERVER-AUTHORITATIVE PK PROTECTION ===
        if (type === 'WORLD_SYNC') {
          const s = (msg.state && typeof msg.state === 'object' ? msg.state : {}) as Record<string, unknown>;
          const x = Number(s.x);
          const y = Number(s.y);
          const z = Number(s.z);
          const yaw = Number(s.yaw);
          if (!Number.isFinite(x) || !Number.isFinite(y) || !Number.isFinite(z) || !Number.isFinite(yaw)) return;
          const existingSlot = worldPeers.get(ws);
          const isNew = !existingSlot;
          const slot: OpenWorldPeerSlot = {
            ws,
            peerId,
            daoName: sanitizeText(s.daoName, 24, 'Đạo Hữu LAN'),
            realmLabel: sanitizeText(s.realmLabel, 32, 'Luyện Khí Sơ Kỳ'),
            realmIndex: Math.max(0, Math.min(10, Math.floor(Number(s.realmIndex) || 0))),
            isImmortal: Boolean(s.isImmortal),
            x: Math.max(-1300, Math.min(1300, x)),
            y: Math.max(-30, Math.min(450, y)),
            z: Math.max(-1300, Math.min(1300, z)),
            vx: Number.isFinite(Number(s.vx)) ? Math.max(-500, Math.min(500, Number(s.vx))) : 0,
            vy: Number.isFinite(Number(s.vy)) ? Math.max(-500, Math.min(500, Number(s.vy))) : 0,
            vz: Number.isFinite(Number(s.vz)) ? Math.max(-500, Math.min(500, Number(s.vz))) : 0,
            yaw,
            hp: Math.max(0, Math.round(Number(s.hp) || 100)),
            maxHp: Math.max(1, Math.round(Number(s.maxHp) || 100)),
            isFlying: Boolean(s.isFlying),
            isMoving: Boolean(s.isMoving),
            isSprinting: Boolean(s.isSprinting),
            isJumping: Boolean(s.isJumping),
            isMeditating: Boolean(s.isMeditating),
            isMounted: Boolean(s.isMounted),
            phenomenonActive: Boolean(s.phenomenonActive),
            pkEnabled: Boolean(s.pkEnabled),
            daoPath: sanitizeText(s.daoPath, 20, 'tieu_dao'),
            flameCount: Math.max(0, Math.min(4, Math.floor(Number(s.flameCount) || 0))),
            swordHex: Math.max(0, Math.min(0xffffff, Math.floor(Number(s.swordHex) || 0x38bdf8))),
            updatedAt: nowMs,
            lastSkillCastAt: existingSlot?.lastSkillCastAt ?? new Map<string, number>(),
          };
          worldPeers.set(ws, slot);
          worldPeerById.set(peerId, slot);
          const onlineCount = worldPeers.size;
          if (isNew) {
            // Send online count + all existing peers immediately to newcomer
            sendJson(ws, { type: 'OVERWORLD_COUNT', onlineCount, channel: 'OVERWORLD_GLOBAL' });
            for (const other of worldPeers.values()) {
              if (other.ws === ws) continue;
              sendJson(ws, {
                type: 'WORLD_PEER_UPDATE',
                onlineCount,
                peer: serializePeer(other),
              });
            }
          }
          broadcastWorld(ws, {
            type: 'WORLD_PEER_UPDATE',
            onlineCount,
            peer: serializePeer(slot),
          });
          return;
        }

        if (type === 'PK_TOGGLE') {
          const nextPk = Boolean(msg.pkEnabled);
          let slot = worldPeers.get(ws);
          if (slot) {
            slot.pkEnabled = nextPk;
            slot.updatedAt = nowMs;
            const onlineCount = worldPeers.size;
            broadcastWorld(ws, {
              type: 'PK_TOGGLE',
              peerId: slot.peerId,
              pkEnabled: slot.pkEnabled,
            });
            broadcastWorld(ws, {
              type: 'WORLD_PEER_UPDATE',
              onlineCount,
              peer: serializePeer(slot),
            });
          } else {
            console.warn('[WS-REJECT]', 'pk_toggle_before_world_sync', type);
          }
          return;
        }

        if (type === 'WORLD_PK_DAMAGE' || type === 'PVP_DAMAGE_DEALT') {
          const attacker = worldPeers.get(ws);
          const targetId = typeof msg.targetPeerId === 'string' ? msg.targetPeerId : typeof msg.targetId === 'string' ? msg.targetId : '';
          const target = worldPeerById.get(targetId);
          if (!attacker || !target || attacker.ws === target.ws) {
            console.warn('[WS-REJECT]', 'pk_damage_missing_peer', type, { peerId, targetId });
            return;
          }
          // STRICT SERVER-SIDE PEACE PROTECTION LAW:
          if (!attacker.pkEnabled || !target.pkEnabled) {
            console.warn('[WS-REJECT]', 'peace_protection_blocked', type, {
              attackerPk: attacker.pkEnabled,
              targetPk: target.pkEnabled,
            });
            sendJson(ws, {
              type: 'WORLD_PK_BLOCKED',
              targetPeerId: target.peerId,
              x: target.x,
              y: target.y,
              z: target.z,
              reason: !attacker.pkEnabled
                ? 'Hãy bật nút PK góc dưới trái để giao chiến!'
                : 'Đối phương đang tắt PK (Hòa Bình)',
            });
            return;
          }
          const validated = validateDamageEvent(msg.damage, attacker.realmIndex, attacker.isImmortal, 0);
          if (!validated.ok) {
            console.warn('[WS-REJECT]', validated.reason, type);
            return;
          }
          sendJson(target.ws, {
            type: 'WORLD_PK_DAMAGE',
            fromPeerId: attacker.peerId,
            fromName: attacker.daoName,
            damage: validated.damage,
          });
          // Confirm hit back to attacker so both screens show crisp floating damage & hit-flash!
          sendJson(attacker.ws, {
            type: 'WORLD_PK_HIT_CONFIRM',
            targetPeerId: target.peerId,
            amount: validated.damage.amount,
            isCrit: validated.damage.isCrit,
            heavy: validated.damage.heavy,
            x: target.x,
            y: target.y,
            z: target.z,
          });
          return;
        }

        if (type === 'WORLD_PK_KO') {
          const victim = worldPeers.get(ws);
          if (!victim) return;
          const killerName = sanitizeText(msg.killerName, 24, 'Tu Sĩ');
          const killerId = sanitizeText(msg.killerId, 48, '');
          broadcastWorld(null, {
            type: 'WORLD_PK_KO',
            killerId,
            killerName,
            victimId: victim.peerId,
            victimName: victim.daoName,
          });
          return;
        }

        if (type === 'WORLD_SKILL_CAST') {
          const sender = worldPeers.get(ws);
          if (!sender) {
            console.warn('[WS-REJECT]', 'world_skill_cast_before_world_sync', type);
            return;
          }
          const ctxRes = msg.context
            ? sanitizeSkillCastContext(msg.context, sender.peerId, sender.isImmortal ? 10 : sender.realmIndex, sender.swordHex)
            : sanitizeSkillCastContext(msg.skill, sender.peerId, sender.isImmortal ? 10 : sender.realmIndex, sender.swordHex);
          if (!ctxRes.ok) {
            console.warn('[WS-REJECT]', ctxRes.reason, type);
            return;
          }
          const c = ctxRes.context;
          // Server-side per-skill minimum cooldown anti-flood for Open-World VFX mirroring (permissive for rapid combos)
          const minCdMs = c.skillId.startsWith('basic') || c.skillId === 'parry' ? 110 : 280;
          const prevCast = sender.lastSkillCastAt.get(c.skillId) ?? 0;
          if (nowMs - prevCast < minCdMs) {
            console.warn('[WS-REJECT]', `world_skill_cooldown_${c.skillId}`, type);
            return;
          }
          sender.lastSkillCastAt.set(c.skillId, nowMs);
          if (sender.lastSkillCastAt.size > 40) sender.lastSkillCastAt.clear();
          broadcastWorld(ws, {
            type: 'WORLD_SKILL_CAST',
            fromPeerId: sender.peerId,
            context: c,
            skill: {
              castId: c.castId,
              skillKind: sanitizeText((msg.skill as Record<string, unknown> | undefined)?.skillKind, 24, 'basic'),
              skillId: c.skillId,
              ox: c.origin[0],
              oy: c.origin[1],
              oz: c.origin[2],
              tx: c.aimTarget[0],
              ty: c.aimTarget[1],
              tz: c.aimTarget[2],
              dx: c.direction[0],
              dy: c.direction[1],
              dz: c.direction[2],
              yaw: Math.atan2(c.direction[0], c.direction[2]),
              major: c.realmIndex,
              flameCount: c.flameCount,
              daoPath: c.daoPath,
              variant: c.variant,
              colorHex: c.colorHex ?? sender.swordHex,
            },
          });
          return;
        }

        // === AUTHORITATIVE 5-STEP SKILL CLASH PROTOCOL (OVERWORLD PK & 1V1 ARENA) ===
        if (type === 'CLASH_INIT') {
          const initRes = sanitizeClashInit(msg);
          if (!initRes.ok) return;
          const init = initRes.init;
          const pairKey = [init.castIdA, init.castIdB].sort().join('|');
          if (clashPairDedupe.has(pairKey)) return;

          // Prevent duplicate clash if either participant is already in a clash
          for (const existing of activeClashes.values()) {
            if (
              existing.casterA === init.casterA ||
              existing.casterB === init.casterA ||
              existing.casterA === init.casterB ||
              existing.casterB === init.casterB
            ) {
              return;
            }
          }

          let wsA: WebSocket | null = null;
          let wsB: WebSocket | null = null;
          let nameA = 'Tu Sĩ A';
          let nameB = 'Tu Sĩ B';
          let channel: string = 'OVERWORLD_GLOBAL';

          const meta = socketToMeta.get(ws);
          if (meta) {
            const room = rooms.get(meta.roomCode);
            if (room && room.inMatch && room.host && room.guest) {
              const isHostA = room.host.peerId === init.casterA;
              wsA = isHostA ? room.host.ws : room.guest.ws;
              wsB = isHostA ? room.guest.ws : room.host.ws;
              nameA = isHostA ? room.host.profile.daoName : room.guest.profile.daoName;
              nameB = isHostA ? room.guest.profile.daoName : room.host.profile.daoName;
              channel = room.code;
            }
          }
          if (!wsA || !wsB) {
            const peerA = worldPeerById.get(init.casterA);
            const peerB = worldPeerById.get(init.casterB);
            if (!peerA || !peerB || !peerA.pkEnabled || !peerB.pkEnabled) return;
            wsA = peerA.ws;
            wsB = peerB.ws;
            nameA = peerA.daoName;
            nameB = peerB.daoName;
            channel = 'OVERWORLD_GLOBAL';
          }

          clashPairDedupe.set(pairKey, nowMs);
          const clashId = `cl_${nowMs.toString(36)}_${Math.random().toString(36).slice(2, 6)}`;
          const session: ServerClashSession = {
            clashId,
            channel,
            castIdA: init.castIdA,
            castIdB: init.castIdB,
            casterA: init.casterA,
            casterB: init.casterB,
            wsA,
            wsB,
            nameA,
            nameB,
            midpoint: init.midpoint,
            colorA: init.colorA,
            colorB: init.colorB,
            powerA: init.powerA,
            powerB: init.powerB,
            skillNameA: init.skillNameA,
            skillNameB: init.skillNameB,
            progress: 0,
            startedAt: nowMs,
            durationMs: 3500,
            tapTimestampsA: [],
            tapTimestampsB: [],
          };
          activeClashes.set(clashId, session);
          broadcastClashPayload(session, {
            type: 'CLASH_START',
            clashId,
            castIdA: session.castIdA,
            castIdB: session.castIdB,
            casterA: session.casterA,
            casterB: session.casterB,
            nameA: session.nameA,
            nameB: session.nameB,
            midpoint: session.midpoint,
            colorA: session.colorA,
            colorB: session.colorB,
            skillNameA: session.skillNameA,
            skillNameB: session.skillNameB,
            durationSec: 3.5,
          });
          return;
        }

        if (type === 'CLASH_TAP') {
          const clashId = typeof msg.clashId === 'string' ? msg.clashId : '';
          const session = activeClashes.get(clashId);
          if (!session) return;
          const isA = session.casterA === peerId;
          const isB = session.casterB === peerId;
          if (!isA && !isB) return;
          // Anti-auto-click: max 15 taps per second per player!
          const stamps = isA ? session.tapTimestampsA : session.tapTimestampsB;
          const cutoff = nowMs - 1000;
          while (stamps.length > 0 && stamps[0] < cutoff) stamps.shift();
          if (stamps.length >= 15) return;
          stamps.push(nowMs);

          const delta = isA
            ? computeClashTapDelta(session.powerA, session.powerB)
            : -computeClashTapDelta(session.powerB, session.powerA);
          session.progress = Math.max(-1, Math.min(1, session.progress + delta));
          return;
        }

        if (type === 'CREATE_ROOM') {
          detachSocket(ws);
          if (rooms.size >= MAX_ROOMS) {
            sendJson(ws, { type: 'ERROR', message: 'Máy chủ LAN đã đạt giới hạn tối đa 50 phòng.' });
            return;
          }
          const code = generateRoomCode();
          if (!code) {
            sendJson(ws, { type: 'ERROR', message: 'Không thể khởi tạo mã phòng mới.' });
            return;
          }
          const config = sanitizeConfig(msg.config);
          const profile = sanitizeProfile(msg.profile, peerId);
          const slot: PvpSlot = {
            ws,
            peerId,
            role: 'host',
            profile,
            ready: false,
            lastState: null,
            lastBlinkMs: 0,
            lastSkillAt: new Map(),
          };
          const room: PvpRoomRecord = {
            code,
            config,
            host: slot,
            guest: null,
            inMatch: false,
            roundNumber: 1,
            hostWins: 0,
            guestWins: 0,
            lastActivityAt: nowMs,
          };
          rooms.set(code, room);
          socketToMeta.set(ws, { roomCode: code, role: 'host', peerId });
          sendJson(ws, { type: 'ROOM_CREATED', roomCode: code, role: 'host', peerId });
          broadcastRoomState(room);
          return;
        }

        if (type === 'JOIN_ROOM') {
          const codeRaw = typeof msg.roomCode === 'string' ? msg.roomCode.trim() : '';
          if (!isValidRoomCode(codeRaw)) {
            sendJson(ws, { type: 'ERROR', message: 'Mã phòng phải gồm đúng 4 chữ số.' });
            return;
          }
          const room = rooms.get(codeRaw);
          if (!room) {
            sendJson(ws, { type: 'ERROR', message: `Không tìm thấy phòng mã ${codeRaw}!` });
            return;
          }
          if (room.guest && room.guest.ws !== ws) {
            sendJson(ws, { type: 'ERROR', message: `Phòng ${codeRaw} đã đủ 2 cao thủ!` });
            return;
          }
          if (room.inMatch) {
            sendJson(ws, { type: 'ERROR', message: `Phòng ${codeRaw} đang tỷ thí, vui lòng chờ ván sau!` });
            return;
          }
          detachSocket(ws);
          const profile = sanitizeProfile(msg.profile, peerId);
          const slot: PvpSlot = {
            ws,
            peerId,
            role: 'guest',
            profile,
            ready: false,
            lastState: null,
            lastBlinkMs: 0,
            lastSkillAt: new Map(),
          };
          room.guest = slot;
          socketToMeta.set(ws, { roomCode: codeRaw, role: 'guest', peerId });
          sendJson(ws, { type: 'ROOM_JOINED', roomCode: codeRaw, role: 'guest', peerId });
          broadcastRoomState(room);
          return;
        }

        if (type === 'LEAVE_ROOM') {
          detachSocket(ws);
          return;
        }

        const meta = socketToMeta.get(ws);
        if (!meta) return;
        const room = rooms.get(meta.roomCode);
        if (!room) return;
        room.lastActivityAt = nowMs;

        const selfSlot = meta.role === 'host' ? room.host : room.guest;
        const oppSlot = meta.role === 'host' ? room.guest : room.host;
        if (!selfSlot) return;

        if (type === 'UPDATE_CONFIG' && meta.role === 'host' && !room.inMatch) {
          room.config = sanitizeConfig(msg.config);
          if (room.host) room.host.ready = false;
          if (room.guest) room.guest.ready = false;
          broadcastRoomState(room);
          return;
        }

        if (type === 'UPDATE_PROFILE') {
          selfSlot.profile = sanitizeProfile(msg.profile, selfSlot.peerId);
          broadcastRoomState(room);
          return;
        }

        if (type === 'SET_READY') {
          selfSlot.ready = Boolean(msg.ready);
          broadcastRoomState(room);
          return;
        }

        if (type === 'START_MATCH' && meta.role === 'host') {
          if (!room.host || !room.guest) {
            sendJson(ws, { type: 'ERROR', message: 'Cần đủ 2 người chơi mới có thể khai chiến!' });
            return;
          }
          room.inMatch = true;
          room.roundNumber = 1;
          room.hostWins = 0;
          room.guestWins = 0;
          room.host.lastState = null;
          room.guest.lastState = null;
          room.host.lastSkillAt.clear();
          room.guest.lastSkillAt.clear();
          const startPayload = {
            type: 'MATCH_BEGIN',
            roomCode: room.code,
            config: room.config,
            roundNumber: room.roundNumber,
            hostWins: room.hostWins,
            guestWins: room.guestWins,
            host: { peerId: room.host.peerId, profile: room.host.profile },
            guest: { peerId: room.guest.peerId, profile: room.guest.profile },
          };
          sendJson(room.host.ws, startPayload);
          sendJson(room.guest.ws, startPayload);
          return;
        }

        if (type === 'REMATCH_REQUEST' || type === 'REMATCH_REQ') {
          selfSlot.ready = true;
          if (room.host?.ready && room.guest?.ready) {
            room.inMatch = true;
            room.roundNumber = 1;
            room.hostWins = 0;
            room.guestWins = 0;
            room.host.ready = false;
            room.guest.ready = false;
            room.host.lastState = null;
            room.guest.lastState = null;
            room.host.lastSkillAt.clear();
            room.guest.lastSkillAt.clear();
            const startPayload = {
              type: 'MATCH_BEGIN',
              roomCode: room.code,
              config: room.config,
              roundNumber: room.roundNumber,
              hostWins: 0,
              guestWins: 0,
              host: { peerId: room.host.peerId, profile: room.host.profile },
              guest: { peerId: room.guest.peerId, profile: room.guest.profile },
            };
            sendJson(room.host.ws, startPayload);
            sendJson(room.guest.ws, startPayload);
          } else {
            broadcastRoomState(room);
          }
          return;
        }

        if (type === 'ROUND_KO' && room.inMatch) {
          const winnerRole: 'host' | 'guest' = meta.role === 'host' ? 'guest' : 'host';
          if (winnerRole === 'host') room.hostWins += 1;
          else room.guestWins += 1;
          const targetWins = room.config.format === 'bo3' ? 2 : 1;
          const matchFinished = room.hostWins >= targetWins || room.guestWins >= targetWins;
          if (matchFinished) {
            room.inMatch = false;
            if (room.host) room.host.ready = false;
            if (room.guest) room.guest.ready = false;
          } else {
            room.roundNumber += 1;
            if (room.host) room.host.lastState = null;
            if (room.guest) room.guest.lastState = null;
          }
          const koPayload = {
            type: 'ROUND_RESULT',
            winnerRole,
            hostWins: room.hostWins,
            guestWins: room.guestWins,
            roundNumber: room.roundNumber,
            matchFinished,
            targetWins,
          };
          sendJson(room.host?.ws, koPayload);
          sendJson(room.guest?.ws, koPayload);
          return;
        }

        // Validated real-time combat relay — never forward raw untrusted client fields!
        if (!room.inMatch || !oppSlot) return;

        if (type === 'STATE_SYNC') {
          const res = validateStateSync(msg.state, selfSlot.lastState, nowMs, selfSlot.lastBlinkMs);
          if (!res.ok) return;
          selfSlot.lastState = { x: res.state.x, y: res.state.y, z: res.state.z, ts: nowMs };
          sendJson(oppSlot.ws, {
            type: 'STATE_SYNC',
            state: res.state,
            fromPeerId: selfSlot.peerId,
            fromRole: meta.role,
          });
          return;
        }

        if (type === 'SKILL_CAST') {
          const matchMajor = getMatchEffectiveMajor(room, selfSlot);
          const res = validateSkillCast(msg.skill, selfSlot.lastSkillAt, nowMs, matchMajor);
          if (!res.ok) {
            const sk = (msg.skill && typeof msg.skill === 'object' ? msg.skill : {}) as Record<string, unknown>;
            console.warn('[WS-REJECT]', res.reason, type, sk.skillId ?? sk.skillKind);
            return;
          }
          if (res.skill.skillKind === 'rift' || res.skill.skillKind === 'skill3' || res.skill.skillKind === 'xuanthu' || res.skill.skillKind === 'time_rewind') {
            selfSlot.lastBlinkMs = nowMs;
          }
          const ctxRes = msg.context
            ? sanitizeSkillCastContext(msg.context, selfSlot.peerId, matchMajor, selfSlot.profile.swordHex)
            : sanitizeSkillCastContext(res.skill, selfSlot.peerId, matchMajor, selfSlot.profile.swordHex);
          if (!ctxRes.ok) {
            console.warn('[WS-REJECT]', ctxRes.reason, type);
          }
          sendJson(oppSlot.ws, {
            type: 'SKILL_CAST',
            skill: res.skill,
            context: ctxRes.ok ? ctxRes.context : undefined,
            fromPeerId: selfSlot.peerId,
            fromRole: meta.role,
          });
          return;
        }

        if (type === 'DAMAGE_EVENT') {
          const matchMajor = getMatchEffectiveMajor(room, selfSlot);
          const isImmortal = room.config.mode === 'real' && selfSlot.profile.isImmortal;
          const ascCount = room.config.mode === 'real' ? selfSlot.profile.ascensionCount : 0;
          const res = validateDamageEvent(msg.damage, matchMajor, isImmortal, ascCount);
          if (!res.ok) {
            console.warn('[WS-REJECT]', res.reason, type);
            return;
          }
          sendJson(oppSlot.ws, {
            type: 'DAMAGE_EVENT',
            damage: res.damage,
            fromPeerId: selfSlot.peerId,
            fromRole: meta.role,
          });
        }
      });

      ws.on('close', () => {
        detachSocket(ws);
        detachWorldPeer(ws);
      });
      ws.on('error', () => {
        detachSocket(ws);
        detachWorldPeer(ws);
      });
    });
  };

  return {
    name: 'pvp-lan-relay',
    configureServer(server) {
      attachRelay(server);
    },
    configurePreviewServer(server) {
      attachRelay(server as unknown as ViteDevServer);
    },
  };
}

export default defineConfig(() => {
  return {
    // Use relative asset paths so the game deploys cleanly to GitHub Pages, Vercel, or any subpath
    base: './',
    plugins: [react(), tailwindcss(), createPvpLanRelayPlugin()],
    resolve: {
      alias: {
        '@': path.resolve(__dirname, '.'),
      },
    },
    build: {
      // Output JS/CSS alongside index.html so GitHub web UI uploads work with zero subfolders
      assetsDir: '',
    },
    server: {
      host: '0.0.0.0',
      port: 3000,
      hmr: process.env.DISABLE_HMR !== 'true',
    },
  };
});
