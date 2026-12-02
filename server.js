import express from 'express'
import http from 'http'
import path from 'path'
import fs from 'fs'
import { spawn } from 'child_process'
import { fileURLToPath } from 'url'
import makeWASocket, {
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion,
  makeCacheableSignalKeyStore,
  proto,
  jidNormalizedUser,
} from '@whiskeysockets/baileys'
import pino from 'pino'
import { Boom } from '@hapi/boom'
import QRCode from 'qrcode'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const app = express()
app.use(express.json({ limit: '256kb' }))
app.use(express.static(path.join(__dirname, 'public')))

const logger = pino({ level: 'warn' })
const SESSION_DIR = path.join(__dirname, 'wa-session')
const CONTACTS_FILE = path.join(__dirname, 'contacts.json')
const CHATS_FILE = path.join(__dirname, 'chats.json')
let sock = null
let lastQRDataUrl = null

const contacts = new Map()
const chatHistory = {}

if (fs.existsSync(CONTACTS_FILE)) {
  try { const d = JSON.parse(fs.readFileSync(CONTACTS_FILE, 'utf8')); for (const k in d) contacts.set(k, d[k]) } catch (e) {}
}
if (fs.existsSync(CHATS_FILE)) {
  try { Object.assign(chatHistory, JSON.parse(fs.readFileSync(CHATS_FILE, 'utf8'))) } catch (e) {}
}

function saveContacts() { try { const obj = {}; contacts.forEach((v, k) => obj[k] = v); fs.writeFileSync(CONTACTS_FILE, JSON.stringify(obj, null, 2)) } catch (e) {} }
function saveChats() { try { fs.writeFileSync(CHATS_FILE, JSON.stringify(chatHistory, null, 2)) } catch (e) {} }

function touchContact(jid, name) {
  if (!jid) return
  const cleanJid = jidNormalizedUser(jid)
  const current = contacts.get(cleanJid)
  const next = name || current || cleanJid.split('@')[0]
  if (current !== next) { contacts.set(cleanJid, next); saveContacts() }
}

function saveMessageToHistory(jid, m) {
  if (!jid || !m.text) return
  const cleanJid = jidNormalizedUser(jid)
  if (!chatHistory[cleanJid]) chatHistory[cleanJid] = []
  const exists = chatHistory[cleanJid].some(x => x.id === m.id && m.id);
  if (!exists) {
    chatHistory[cleanJid].push(m)
    if (chatHistory[cleanJid].length > 1000) chatHistory[cleanJid].shift()
    saveChats()
  }
}

let eventSeq = 0
const eventQueue = []
const waiters = []

function queueEvent(data) {
  eventSeq += 1
  eventQueue.push({ id: eventSeq, data })
  if (eventQueue.length > 1000) eventQueue.shift()
  flushWaiters()
}

function flushWaiters() {
  while (waiters.length > 0) {
    const w = waiters.shift()
    clearTimeout(w.timer)
    const pending = []
    for (let i = 0; i < eventQueue.length; i++) if (eventQueue[i].id > w.since) pending.push(eventQueue[i])
    w.res.json({ events: pending, cursor: eventSeq, state: getState() })
  }
}

function getState() { return { connected: !!(sock && sock.user), me: sock ? sock.user : null, qr: lastQRDataUrl } }

async function startWA() {
  const { state, saveCreds } = await useMultiFileAuthState(SESSION_DIR)
  let version = [2, 3000, 1043857760]
  try { const latest = await fetchLatestBaileysVersion(); if (latest && latest.version[2] > version[2]) version = latest.version } catch (e) {}

  sock = makeWASocket({
    version, logger, printQRInTerminal: false, syncFullHistory: true,
    auth: { creds: state.creds, keys: makeCacheableSignalKeyStore(state.keys, logger) },
    browser: ['WA Companion', 'Safari', '1.0.0'],
    platform: proto.ClientPayload.UserAgent.Platform.MACOS,
  })

  sock.ev.on('creds.update', saveCreds)

  sock.ev.on('connection.update', async (u) => {
    const { connection, lastDisconnect, qr } = u
    if (qr) { lastQRDataUrl = await QRCode.toDataURL(qr, { width: 480, margin: 1, errorCorrectionLevel: 'M' }); queueEvent({ type: 'qr', dataUrl: lastQRDataUrl }) }
    if (connection === 'open') { lastQRDataUrl = null; queueEvent({ type: 'connected', me: sock.user }) }
    if (connection === 'close') {
      const code = new Boom(lastDisconnect?.error)?.output?.statusCode
      queueEvent({ type: 'disconnected', reason: DisconnectReason[code] ?? code })
      if (code === DisconnectReason.loggedOut || code === 405) return
      setTimeout(startWA, 2000)
    }
  })

  sock.ev.on('call', (calls) => {
    for (const call of calls) {
      if (call.status === 'offer') {
        touchContact(call.from, null)
        queueEvent({ type: 'incoming_call', from: call.from, isVideo: call.isVideo, callId: call.id })
      }
    }
  })

  sock.ev.on('messaging-history.set', ({ chats, contacts: hContacts, messages }) => {
    if (hContacts) for (const c of hContacts) touchContact(c.id, c.name || c.notify)
    if (chats) for (const c of chats) touchContact(c.id, c.name || c.notify)
    if (messages) for (const m of messages) {
      if (!m.message) continue
      const jid = m.key.remoteJid
      touchContact(jid, m.pushName)
      const text = m.message.conversation ?? m.message.extendedTextMessage?.text ?? m.message.imageMessage?.caption ?? ''
      if (text) {
        const msgObj = { id: m.key.id, from: jid, fromMe: !!m.key.fromMe, pushName: m.pushName || '', text, ts: Number(m.messageTimestamp) || Math.floor(Date.now() / 1000) }
        saveMessageToHistory(jid, msgObj)
        queueEvent({ type: 'message', ...msgObj })
      }
    }
    queueEvent({ type: 'contacts_changed' })
  })

  sock.ev.on('contacts.upsert', (l) => { for (const c of l) touchContact(c.id, c.name || c.notify); queueEvent({ type: 'contacts_changed' }) })
  sock.ev.on('contacts.update', (l) => { for (const c of l) touchContact(c.id, c.name || c.notify); queueEvent({ type: 'contacts_changed' }) })

  sock.ev.on('messages.upsert', ({ messages, type }) => {
    if (type !== 'notify' && type !== 'append') return
    for (const m of messages) {
      if (!m.message) continue
      const jid = m.key.remoteJid
      touchContact(jid, m.pushName)
      const text = m.message.conversation ?? m.message.extendedMessage?.text ?? m.message.imageMessage?.caption ?? ''
      if (text) {
        const msgObj = { id: m.key.id, from: jid, fromMe: !!m.key.fromMe, pushName: m.pushName || '', text, ts: Number(m.messageTimestamp) || Math.floor(Date.now() / 1000) }
        saveMessageToHistory(jid, msgObj)
        queueEvent({ type: 'message', ...msgObj })
      }
    }
    queueEvent({ type: 'contacts_changed' })
  })
}

app.get('/contacts', (req, res) => { const out = []; contacts.forEach((name, jid) => out.push({ jid, name })); res.json(out) })
app.get('/history/:jid', (req, res) => { res.json(chatHistory[jidNormalizedUser(req.params.jid)] || []) })

app.get('/me', (req, res) => {
  if (!sock || !sock.user) return res.json({ connected: false })
  res.json({ connected: true, id: sock.user.id, name: sock.user.name || sock.user.verifiedName || sock.user.id.split(':')[0], phone: sock.user.id.split(':')[0].split('@')[0] })
})

app.get('/avatar/:jid', async (req, res) => {
  if (!sock || !sock.user) return res.status(404).send('no pic')
  try {
    const url = await sock.profilePictureUrl(req.params.jid, 'image')
    if (url) {
      const response = await fetch(url)
      res.set('Content-Type', response.headers.get('content-type') || 'image/jpeg')
      res.set('Cache-Control', 'public, max-age=86400')
      res.send(Buffer.from(await response.arrayBuffer()))
    } else res.status(404).send('no pic')
  } catch (e) { res.status(404).send('no pic') }
})

app.get('/download/:jid', async (req, res) => {
  const jid = req.params.jid
  const name = contacts.get(jid) || jid.split('@')[0]
  const phone = jid.split('@')[0]
  let vcard = `BEGIN:VCARD\nVERSION:3.0\nFN:${name}\nTEL;TYPE=CELL:+${phone}\n`
  try {
    const url = await sock.profilePictureUrl(jid, 'image')
    if (url) {
      const response = await fetch(url)
      vcard += `PHOTO;ENCODING=b;TYPE=JPEG:${Buffer.from(await response.arrayBuffer()).toString('base64')}\n`
    }
  } catch (e) {}
  vcard += `END:VCARD`
  res.setHeader('Content-Type', 'text/vcard')
  res.setHeader('Content-Disposition', `attachment; filename="${phone}.vcf"`)
  res.send(vcard)
})

// --- THE BYPASS: MJPEG STREAM (Native FFmpeg) ---
app.get('/stream', (req, res) => {
  res.setHeader('Content-Type', 'multipart/x-mixed-replace; boundary=frame');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  
  // Spawn native termux ffmpeg to generate the live test pattern
  const ffmpeg = spawn('ffmpeg', [
    '-f', 'lavfi',
    '-i', 'testsrc=size=640x480:rate=15',
    '-f', 'mpjpeg',
    '-q:v', '5',
    '-'
  ]);

  // Pipe the video directly to the iPhone
  ffmpeg.stdout.pipe(res);

  req.on('close', () => {
    ffmpeg.kill('SIGKILL');
  });

  ffmpeg.stderr.on('data', () => {
    // Ignore ffmpeg logs to keep console clean
  });
});

app.get('/poll', (req, res) => {
  let since = parseInt(req.query.since, 10) || 0
  if (since > eventSeq) since = 0
  const pending = []
  for (let i = 0; i < eventQueue.length; i++) if (eventQueue[i].id > since) pending.push(eventQueue[i])
  if (pending.length > 0) return res.json({ events: pending, cursor: eventSeq, state: getState() })
  const entry = { res, since, timer: null }
  entry.timer = setTimeout(() => { const idx = waiters.indexOf(entry); if (idx >= 0) waiters.splice(idx, 1); res.json({ events: [], cursor: eventSeq, state: getState() }) }, 25000)
  waiters.push(entry)
  req.on('close', () => { clearTimeout(entry.timer); const idx = waiters.indexOf(entry); if (idx >= 0) waiters.splice(idx, 1) })
})

app.post('/send', async (req, res) => {
  if (!sock || !sock.user) return res.status(503).json({ error: 'not connected' })
  const jid = String(req.body?.jid || '').trim()
  const text = String(req.body?.text || '')
  const tempId = String(req.body?.tempId || '')
  if (!jid || !text) return res.status(400).json({ error: 'jid and text required' })
  try {
    const target = jid.indexOf('@') >= 0 ? jid : jid.replace(/\D/g, '') + '@s.whatsapp.net'
    touchContact(target, contacts.get(target))
    const result = await sock.sendMessage(target, { text })
    const msgObj = { id: result && result.key && result.key.id, fromMe: true, from: target, pushName: '', text, ts: Math.floor(Date.now() / 1000), tempId }
    saveMessageToHistory(target, msgObj)
    queueEvent({ type: 'message', ...msgObj })
    queueEvent({ type: 'contacts_changed' })
    res.json({ ok: true })
  } catch (e) { res.status(500).json({ error: String((e && e.message) || e) }) }
})

app.post('/logout', async (req, res) => {
  if (!sock) return res.json({ ok: true })
  try { await sock.logout(); res.json({ ok: true }) } catch (e) { res.status(500).json({ error: String((e && e.message) || e) }) }
})

app.post('/fake-call', (req, res) => {
  const jid = String(req.body?.jid || '');
  if (!jid) return res.status(400).json({ error: 'jid required' });
  queueEvent({ type: 'incoming_call', from: jid, isVideo: false });
  res.json({ ok: true });
});

startWA().catch(console.error)
const PORT = process.env.PORT || 3000
http.createServer(app).listen(PORT, '0.0.0.0', () => { console.log(`[+] http://0.0.0.0:${PORT}`) })
