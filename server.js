/**
 * Serveur de signalisation pour l'app "Veille" (caméra de surveillance P2P).
 *
 * Rôle : ne transporte JAMAIS le flux vidéo (ça, c'est du WebRTC direct
 * entre les deux appareils). Il sert uniquement à faire se rencontrer
 * le PC (émetteur) et le téléphone (spectateur) : échange de l'offre,
 * de la réponse, et des candidats ICE.
 *
 * Installation :
 *   npm install
 *   node server.js
 *
 * Le serveur écoute sur le port défini par la variable d'environnement
 * PORT, ou 3000 par défaut.
 */

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' } // en production, remplace '*' par le domaine exact du client
});

const PORT = process.env.PORT || 3000;

// Sert le client statique s'il est placé dans ./public (optionnel)
app.use(express.static('public'));
app.get('/health', (req, res) => res.json({ ok: true, rooms: rooms.size }));

/**
 * État des rooms en mémoire.
 * rooms: Map<roomCode, { pin: string|null, senderId: string|null, viewerId: string|null }>
 * Une room = un couple (1 émetteur, 1 spectateur maximum), pour éviter
 * les connexions simultanées non désirées (demande #9 du cahier des charges).
 */
const rooms = new Map();

function getOrCreateRoom(code) {
  if (!rooms.has(code)) {
    rooms.set(code, { pin: null, senderId: null, viewerId: null });
  }
  return rooms.get(code);
}

function roomIsEmpty(room) {
  return !room.senderId && !room.viewerId;
}

io.on('connection', (socket) => {
  console.log(`[+] connexion ${socket.id}`);

  /**
   * Un appareil rejoint une room en tant qu'émetteur ou spectateur.
   * payload: { room: string, role: 'sender'|'viewer', pin?: string }
   */
  socket.on('join', (payload, ack) => {
    const { room: code, role, pin } = payload || {};
    if (!code || !['sender', 'viewer'].includes(role)) {
      return ack?.({ ok: false, error: 'Requête invalide.' });
    }

    const room = getOrCreateRoom(code);

    // Vérification du PIN si l'émetteur en a défini un
    if (role === 'viewer' && room.pin && room.pin !== pin) {
      return ack?.({ ok: false, error: 'Code PIN incorrect.' });
    }

    if (role === 'sender') {
      if (room.senderId && room.senderId !== socket.id) {
        return ack?.({ ok: false, error: 'Un émetteur diffuse déjà sur ce code.' });
      }
      room.senderId = socket.id;
      if (pin) room.pin = pin;
    } else {
      if (room.viewerId && room.viewerId !== socket.id) {
        return ack?.({ ok: false, error: 'Un spectateur est déjà connecté à cette caméra.' });
      }
      room.viewerId = socket.id;
    }

    socket.data.room = code;
    socket.data.role = role;
    socket.join(code);

    ack?.({ ok: true });

    // Informe l'autre partie qu'un pair est disponible
    socket.to(code).emit('peer-joined', { role });
    console.log(`[room ${code}] ${role} rejoint (${socket.id})`);
  });

  /**
   * Relaie les messages WebRTC (offer / answer / ice candidate)
   * sans les interpréter — le serveur ne voit jamais le flux vidéo.
   */
  socket.on('signal', (payload) => {
    const code = socket.data.room;
    if (!code) return;
    socket.to(code).emit('signal', payload);
  });

  socket.on('leave', () => cleanup(socket));
  socket.on('disconnect', () => cleanup(socket));

  function cleanup(socket) {
    const code = socket.data.room;
    if (!code) return;
    const room = rooms.get(code);
    if (!room) return;

    if (room.senderId === socket.id) room.senderId = null;
    if (room.viewerId === socket.id) room.viewerId = null;

    socket.to(code).emit('peer-left', { role: socket.data.role });

    if (roomIsEmpty(room)) rooms.delete(code); // ménage mémoire
    console.log(`[room ${code}] ${socket.data.role} parti (${socket.id})`);
  }
});

server.listen(PORT, () => {
  console.log(`Serveur de signalisation "Veille" en écoute sur le port ${PORT}`);
});
