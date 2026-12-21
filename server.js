const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const crypto = require('crypto');
const path = require('path');
const fs = require('fs');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, maxPayload: 16 * 1024, perMessageDeflate: false });
const PORT = process.env.PORT || 3013;
const players = new Map();
const sessions = new Map();
const alliances = new Map();
const wallets = new Map();
// Wallets are persisted to a JSON file. On Render, set DATA_DIR to the mounted disk path (for example /var/data).
const walletDataDir = process.env.DATA_DIR || path.join(__dirname, 'data');
const walletFile = path.join(walletDataDir, 'wallets.json');
function loadWallets() {
  try {
    const raw = JSON.parse(fs.readFileSync(walletFile, 'utf8'));
    if (raw && typeof raw === 'object' && !Array.isArray(raw)) {
      for (const [key, value] of Object.entries(raw)) {
        if (typeof key === 'string' && key.length <= 160) wallets.set(key, cleanWallet(value, 500));
      }
    }
  } catch (err) {
    if (err.code !== 'ENOENT') console.error('Wallet load failed:', err.message);
  }
}
function saveWallets() {
  try {
    fs.mkdirSync(walletDataDir, { recursive: true });
    const tempFile = walletFile + '.tmp';
    fs.writeFileSync(tempFile, JSON.stringify(Object.fromEntries(wallets)), 'utf8');
    fs.renameSync(tempFile, walletFile);
    return true;
  } catch (err) {
    console.error('Wallet save failed:', err.message);
    return false;
  }
}
function setWallet(clientKey, value) {
  const amount = cleanWallet(value, 500);
  const hadPrevious = wallets.has(clientKey);
  const previous = wallets.get(clientKey);
  wallets.set(clientKey, amount);
  if (!saveWallets()) {
    if (hadPrevious) wallets.set(clientKey, previous); else wallets.delete(clientKey);
    return false;
  }
  return true;
}

const prisons = new Map();
const bannedKeys = new Set();
const pvpDuels = new Map();
const pvpCooldowns = new Map();
const adminAudit = [];
const PVP_ZONE = { x: 120, z: 120, radius: 32 };
const PVP_LOBBY = { x: -140, z: -100, radius: 8 };
const policeKeys = new Set((process.env.POLICE_CLIENT_KEYS || '').split(',').map(v=>v.trim()).filter(Boolean));
const adminKeys = new Set((process.env.ADMIN_CLIENT_KEYS || '').split(',').map(v=>v.trim()).filter(Boolean));
const adminPassword = 'MamadNox_01'; // Fixed admin password requested by the project owner.
const PRISON = { x: 145, z: -145, half: 6, duration: 300000 };
function prisonRecord(clientKey) { const p=prisons.get(clientKey); return p && Date.now()<p.until ? p : null; }
function jailPosition(player) { player.x=PRISON.x; player.z=PRISON.z; player.inCar=false; }

const HEARTBEAT_MS = 30000;
const SNAPSHOT_MS = 250;

app.use(express.static(path.join(__dirname, 'public'), { extensions: ['html'], setHeaders: (res, filePath) => { if (filePath.endsWith('.html')) res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate'); } }));
app.get('/health', (_req, res) => res.json({ ok: true, players: players.size, version: '1.4.9' }));
app.get('/version', (_req, res) => res.json({ version: '1.4.9', adminMoneyFix: true, walletPersistence: true }));
function cleanName(value) { return String(value || 'بازیکن').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, 18) || 'بازیکن'; }
function cleanClientKey(value) { return /^[a-zA-Z0-9._:-]{8,120}$/.test(String(value || '')) ? String(value) : null; }
function send(ws, data) { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data)); }
function snapshot() { return [...players.values()].map(p => { const jail=prisonRecord(p.clientKey); return ({ id:p.id,name:p.name,x:p.x,z:p.z,rotation:p.rotation,inCar:p.inCar,isPrisoner:!!jail,prisonUntil:jail?.until||0 }); }); }
function aName(id) { return players.get(id)?.name || 'بازیکن'; }
function cleanWallet(value, fallback=500) { const n=Number(value); return Number.isFinite(n) ? Math.max(0,Math.min(100000000,Math.floor(n))) : fallback; }
loadWallets();
function broadcast(data, except = null) { const text = JSON.stringify(data); for (const client of wss.clients) if (client !== except && client.readyState === WebSocket.OPEN) client.send(text); }
function allianceView(a) {
  return { id:a.id, name:a.name, leader:a.leader, members:a.members.map(m=>({id:m.id,name:m.name})), memberCount:a.members.length };
}
function sendAllianceList(ws) {
  const player=ws.playerId && players.get(ws.playerId);
  const own=player?.allianceId ? alliances.get(player.allianceId) : null;
  send(ws,{type:'allianceList',own:own?allianceView(own):null,alliances:[...alliances.values()].map(allianceView)});
}
function removePlayer(ws) {
  const id = ws.playerId;
  if (!id) return;
  const player = players.get(id);
  if (player && player.ws === ws) {
    players.delete(id);
    if (sessions.get(player.clientKey) === id) sessions.delete(player.clientKey);
    for (const a of alliances.values()) {
      const member=a.members.find(m=>m.clientKey===player.clientKey);
      if(member) member.online=false;
    }
    broadcast({ type: 'leave', id });
    for (const client of wss.clients) if(client.readyState===WebSocket.OPEN) sendAllianceList(client);
  }
  ws.playerId = null;
}
wss.on('connection', ws => {
  ws.isAlive = true; ws.lastChatAt = 0;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let msg; try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg.type !== 'string') return;
    if (msg.type === 'join') {
      const clientKey = cleanClientKey(msg.clientKey);
      if (!clientKey) { send(ws, { type: 'error', message: 'کلید اتصال نامعتبر است' }); return; }
      if (bannedKeys.has(clientKey)) { send(ws,{type:'error',message:'دسترسی این حساب به شهر مسدود شده است.'}); ws.close(); return; }
      const hasAdminLogin = !!(msg.adminAuth && typeof msg.adminAuth.username==='string' && typeof msg.adminAuth.password==='string');
      if (msg.adminMoney !== undefined && !hasAdminLogin) { send(ws,{type:'error',message:'برای تعیین پول ادمین باید ابتدا ورود مدیر تأیید شود.'}); return; }
      let authenticatedAdmin = false;
      if (hasAdminLogin) {
        if (!adminPassword || !msg.adminAuth.username.trim() || msg.adminAuth.password !== adminPassword) {
          send(ws,{type:'adminLoginFailed',message:'نام کاربری یا رمز عبور اشتباه است!'});
          setTimeout(() => { try { ws.close(1008, 'Invalid admin credentials'); } catch {} }, 150);
          return;
        }
        authenticatedAdmin = true;
        console.log('[ADMIN AUTH] accepted username:', msg.adminAuth.username.trim());
      }

      // Apply the requested starting balance atomically during join, before welcome.
      let adminMoneyApplied = false;
      if (msg.adminMoney !== undefined) {
        const requestedAmount = Number(msg.adminMoney);
        if (!authenticatedAdmin) {
          send(ws, { type: 'adminMoneySaveFailed', message: 'ورود مدیر تأیید نشده است؛ پول اعمال نشد.' });
          return;
        }
        if (!Number.isSafeInteger(requestedAmount) || requestedAmount < 0 || requestedAmount > 100000000) {
          send(ws, { type: 'adminMoneySaveFailed', message: 'مبلغ پول نامعتبر است.' });
          return;
        }
        // The admin field means ADD this amount to the existing wallet, not replace it.
        const currentBalance = wallets.has(clientKey) ? wallets.get(clientKey) : cleanWallet(msg.wallet, 500);
        const newBalance = currentBalance + requestedAmount;
        if (!Number.isSafeInteger(newBalance) || newBalance > 100000000) {
          send(ws, { type: 'adminMoneySaveFailed', message: 'موجودی با این مبلغ از سقف ۱۰۰٬۰۰۰٬۰۰۰ سکه بیشتر می‌شود.' });
          return;
        }
        if (!setWallet(clientKey, newBalance)) {
          send(ws, { type: 'adminMoneySaveFailed', message: 'ذخیره پول ناموفق بود؛ پوشه data اجازه نوشتن ندارد.' });
          return;
        }
        adminMoneyApplied = true;
        console.log('[ADMIN STARTING MONEY] added to wallet', { clientKey, added: requestedAmount, balance: newBalance });
      }

      const oldId = sessions.get(clientKey);
      if (oldId) { const old = players.get(oldId); if (old) { send(old.ws, { type: 'replaced' }); old.ws.close(); players.delete(oldId); } }
      const id = crypto.randomUUID();
      if (!wallets.has(clientKey)) {
        if (!setWallet(clientKey, msg.wallet)) {
          send(ws, { type: 'walletSaveFailed', message: 'ذخیره کیف پول ناموفق بود؛ پوشه data اجازه نوشتن ندارد.' });
          return;
        }
      }
      const player = { id, ws, clientKey, name: cleanName(msg.name), x: 0, z: 0, rotation: 0, inCar: false, isPolice: policeKeys.has(clientKey), isAdmin: authenticatedAdmin };
      const priorJail=prisons.get(clientKey); const jail=prisonRecord(clientKey); if(jail)jailPosition(player); else if(priorJail){prisons.delete(clientKey);player.x=PRISON.x+10;player.z=PRISON.z+2;}
      players.set(id, player); sessions.set(clientKey, id); ws.playerId = id;
      for (const a of alliances.values()) { const member=a.members.find(m=>m.clientKey===clientKey); if(member){member.online=true;member.id=id;player.allianceId=a.id;} }
      const currentWallet = wallets.get(clientKey) ?? 500;
      send(ws, { type: 'welcome', id, money: currentWallet, adminMoneyApplied, adminMoney: adminMoneyApplied ? currentWallet : null, adminMoneyAdded: adminMoneyApplied ? Number(msg.adminMoney) : null, isPolice:player.isPolice, isAdmin:player.isAdmin, pvpZone:PVP_ZONE, prison: jail ? {until:jail.until,x:PRISON.x,z:PRISON.z}:null, players: snapshot().filter(p => p.id !== id) });
      sendAllianceList(ws);
      broadcast({ type: 'join', player: { id, name: player.name, x: 0, z: 0, rotation: 0, inCar: false } }, ws);
      return;
    }
    const player = ws.playerId && players.get(ws.playerId);
    if (!player || player.ws !== ws) return;
    if (msg.type === 'state') {
      const x = Number(msg.x), z = Number(msg.z), rotation = Number(msg.rotation);
      if (![x, z, rotation].every(Number.isFinite) || Math.abs(x) > 1000 || Math.abs(z) > 1000) return;
      const jail=prisonRecord(player.clientKey);
      if(jail){jailPosition(player);send(ws,{type:'prisonState',until:jail.until,x:PRISON.x,z:PRISON.z});}
      else {player.x = x; player.z = z; player.rotation = rotation; player.inCar = msg.inCar === true;}
    } else if (msg.type === 'pvp:challenge') {
      const target=players.get(String(msg.targetId||''));
      if(!target||target.id===player.id){send(ws,{type:'pvpResult',ok:false,message:'بازیکن موردنظر پیدا نشد.'});return;}
      if(Math.hypot(player.x-PVP_LOBBY.x,player.z-PVP_LOBBY.z)>PVP_LOBBY.radius || Math.hypot(target.x-PVP_LOBBY.x,target.z-PVP_LOBBY.z)>PVP_LOBBY.radius){send(ws,{type:'pvpResult',ok:false,message:'برای درخواست مبارزه، هر دو بازیکن باید داخل سالن مبارزه PVP باشند.'});return;}
      const duelId=crypto.randomUUID();
      pvpDuels.set(duelId,{id:duelId,a:player.id,b:target.id,accepted:false,scoreA:0,scoreB:0,expires:Date.now()+60000});
      send(target.ws,{type:'pvpInvite',duelId,from:player.id,name:player.name});
      send(ws,{type:'pvpResult',ok:true,message:'درخواست مبارزه ارسال شد.'});
    } else if (msg.type === 'pvp:accept') {
      const duel=pvpDuels.get(String(msg.duelId||''));
      if(!duel||duel.b!==player.id||duel.expires<Date.now()){send(ws,{type:'pvpResult',ok:false,message:'درخواست مبارزه معتبر نیست.'});return;}
      duel.accepted=true;
      const a=players.get(duel.a),b=players.get(duel.b);
      if(!a||!b){pvpDuels.delete(duel.id);return;}
      // پس از قبول هر دو نفر، آن‌ها به میدان باز PVP روی نقشه منتقل می‌شوند.
      a.x=PVP_ZONE.x-3;a.z=PVP_ZONE.z;b.x=PVP_ZONE.x+3;b.z=PVP_ZONE.z;
      send(a.ws,{type:'pvpStarted',duelId:duel.id,opponent:b.name,x:a.x,z:a.z});
      send(b.ws,{type:'pvpStarted',duelId:duel.id,opponent:a.name,x:b.x,z:b.z});
      broadcast({type:'state',id:a.id,x:a.x,z:a.z,rotation:0,inCar:false},a.ws);
      broadcast({type:'state',id:b.id,x:b.x,z:b.z,rotation:0,inCar:false},b.ws);
    } else if (msg.type === 'pvp:hit') {
      const duel=[...pvpDuels.values()].find(d=>d.accepted&&(d.a===player.id||d.b===player.id));
      const now=Date.now(),last=pvpCooldowns.get(player.id)||0;
      if(!duel||now-last<900){send(ws,{type:'pvpResult',ok:false,message:'مبارزه فعال نیست یا باید کمی صبر کنی.'});return;}
      const targetId=duel.a===player.id?duel.b:duel.a,target=players.get(targetId);
      if(!target||Math.hypot(player.x-target.x,player.z-target.z)>5){send(ws,{type:'pvpResult',ok:false,message:'حریف باید حداکثر ۵ متر فاصله داشته باشد.'});return;}
      pvpCooldowns.set(player.id,now);
      if(duel.a===player.id)duel.scoreA++;else duel.scoreB++;
      const score={a:duel.scoreA,b:duel.scoreB};
      send(ws,{type:'pvpScore',score,opponent:target.name});
      send(target.ws,{type:'pvpScore',score,opponent:player.name});
      if(duel.scoreA>=5||duel.scoreB>=5){
        const winner=duel.scoreA>=5?aName(duel.a):aName(duel.b);
        send(ws,{type:'pvpEnded',message:'مبارزه تمام شد؛ برنده: '+winner});
        send(target.ws,{type:'pvpEnded',message:'مبارزه تمام شد؛ برنده: '+winner});
        pvpDuels.delete(duel.id);
      }
    } else if (msg.type === 'admin:setStartingMoney') {
      if (!player.isAdmin) { send(ws, { type: 'adminStartingMoneyResult', ok: false, message: 'ورود مدیر تأیید نشده است؛ پول اعمال نشد.' }); return; }
      const amount = Number(msg.amount);
      if (!Number.isSafeInteger(amount) || amount < 0 || amount > 100000000) {
        send(ws, { type: 'adminStartingMoneyResult', ok: false, message: 'مبلغ پول نامعتبر است.' }); return;
      }
      if (!setWallet(player.clientKey, amount)) {
        send(ws, { type: 'adminStartingMoneyResult', ok: false, message: 'ذخیره پول ناموفق بود؛ پوشه data اجازه نوشتن ندارد.' }); return;
      }
      console.log('[ADMIN STARTING MONEY] saved', { clientKey: player.clientKey, amount });
      send(ws, { type: 'walletUpdate', money: amount, source: 'admin-starting-money' });
      send(ws, { type: 'adminStartingMoneyResult', ok: true, amount });
    } else if (msg.type === 'admin:broadcast') {
      if(!player.isAdmin){send(ws,{type:'adminResult',ok:false,message:'دسترسی مدیر ندارید.'});return;}
      const text=String(msg.text||'').replace(/[<>\\u0000-\\u001f]/g,'').trim().slice(0,220);
      if(!text){send(ws,{type:'adminResult',ok:false,message:'متن پیام خالی است.'});return;}
      broadcast({type:'serverNotice',text});
      adminAudit.push({at:Date.now(),admin:player.name,action:'broadcast',detail:text});
      if(adminAudit.length>100)adminAudit.shift();
      send(ws,{type:'adminResult',ok:true,message:'پیام همگانی ارسال شد.'});
    } else if (msg.type === 'admin:logs') {
      if(!player.isAdmin){send(ws,{type:'adminResult',ok:false,message:'دسترسی مدیر ندارید.'});return;}
      send(ws,{type:'adminLogs',logs:adminAudit.slice(-30).reverse()});
    } else if (msg.type === 'admin:list') {
      if(!player.isAdmin){send(ws,{type:'adminResult',ok:false,message:'دسترسی مدیر ندارید.'});return;}
      send(ws,{type:'adminPlayers',players:[...players.values()].map(p=>({id:p.id,name:p.name,money:wallets.get(p.clientKey)??500,isPrisoner:!!prisonRecord(p.clientKey),clientKey:p.clientKey}))});
    } else if (msg.type === 'admin:wallet') {
      if(!player.isAdmin){send(ws,{type:'adminResult',ok:false,message:'دسترسی مدیر ندارید.'});return;}
      const target=players.get(String(msg.targetId||'')), amount=Number(msg.amount);
      if(!target||!Number.isSafeInteger(amount)||amount<0||amount>100000000){send(ws,{type:'adminResult',ok:false,message:'بازیکن یا مبلغ نامعتبر است.'});return;}
      // Do not report success or update the player's HUD unless the wallet was actually written to disk.
      if(!setWallet(target.clientKey,amount)){
        send(ws,{type:'adminResult',ok:false,message:'❌ ذخیره پول انجام نشد؛ اجازه نوشتن در پوشه data را بررسی کن.'});
        return;
      }
      adminAudit.push({at:Date.now(),admin:player.name,action:'wallet',detail:target.name+' = '+amount});
      if(adminAudit.length>100)adminAudit.shift();
      send(target.ws,{type:'walletUpdate',money:amount,source:'admin-panel'});
      send(ws,{type:'adminResult',ok:true,message:'✅ موجودی '+target.name+' روی سرور ذخیره و به‌روزرسانی شد: '+amount+' سکه.'});
    } else if (msg.type === 'admin:ban') {
      if(!player.isAdmin){send(ws,{type:'adminResult',ok:false,message:'دسترسی مدیر ندارید.'});return;}
      const target=players.get(String(msg.targetId||''));if(!target){send(ws,{type:'adminResult',ok:false,message:'بازیکن پیدا نشد.'});return;}
      bannedKeys.add(target.clientKey);adminAudit.push({at:Date.now(),admin:player.name,action:'ban',detail:target.name});send(target.ws,{type:'error',message:'دسترسی شما توسط مدیر مسدود شد.'});target.ws.close();
      send(ws,{type:'adminResult',ok:true,message:'بازیکن مسدود شد.'});
    } else if (msg.type === 'admin:unban') {
      if(!player.isAdmin){send(ws,{type:'adminResult',ok:false,message:'دسترسی مدیر ندارید.'});return;}
      const key=cleanClientKey(msg.clientKey);if(!key){send(ws,{type:'adminResult',ok:false,message:'کلید بازیکن نامعتبر است.'});return;}
      bannedKeys.delete(key);send(ws,{type:'adminResult',ok:true,message:'در صورت مسدود بودن، دسترسی بازیکن آزاد شد.'});
    } else if (msg.type === 'police:arrest') {
      if(!player.isPolice){send(ws,{type:'policeResult',ok:false,message:'فقط مأمور پلیس اجازه بازداشت دارد.'});return;}
      const target=players.get(String(msg.targetId||''));
      if(!target||target.id===player.id){send(ws,{type:'policeResult',ok:false,message:'بازیکن موردنظر پیدا نشد.'});return;}
      if(prisonRecord(target.clientKey)){send(ws,{type:'policeResult',ok:false,message:'این بازیکن از قبل در زندان است.'});return;}
      if(Math.hypot(player.x-target.x,player.z-target.z)>5){send(ws,{type:'policeResult',ok:false,message:'برای بازداشت باید تا ۵ متری بازیکن نزدیک شوی.'});return;}
      const jail={until:Date.now()+PRISON.duration};prisons.set(target.clientKey,jail);jailPosition(target);
      send(ws,{type:'policeResult',ok:true,message:'بازیکن به مدت ۵ دقیقه بازداشت شد.'});
      send(target.ws,{type:'prisonState',until:jail.until,x:PRISON.x,z:PRISON.z});
      broadcast({type:'playerJailed',id:target.id,until:jail.until});
    } else if (msg.type === 'transfer') {
      const targetId=String(msg.targetId||'');
      const target=players.get(targetId);
      const amount=Number(msg.amount);
      if(!target||target.id===player.id){send(ws,{type:'transferResult',ok:false,message:'بازیکن انتخاب‌شده در دسترس نیست.',money:wallets.get(player.clientKey)??500});return;}
      if(!Number.isInteger(amount)||amount<1||amount>100000){send(ws,{type:'transferResult',ok:false,message:'مبلغ انتقال معتبر نیست.',money:wallets.get(player.clientKey)??500});return;}
      const distance=Math.hypot(player.x-target.x,player.z-target.z);
      if(distance>10){send(ws,{type:'transferResult',ok:false,message:'برای انتقال باید حداکثر ۱۰ متر به دوستت نزدیک باشی.',money:wallets.get(player.clientKey)??500});return;}
      const fromMoney=wallets.get(player.clientKey)??500;
      const toMoney=wallets.get(target.clientKey)??500;
      if(fromMoney<amount){send(ws,{type:'transferResult',ok:false,message:'موجودی کافی نداری.',money:fromMoney});return;}
      setWallet(player.clientKey,fromMoney-amount);
      setWallet(target.clientKey,toMoney+amount);
      send(ws,{type:'transferResult',ok:true,message:`${amount} سکه به ${target.name} فرستادی.`,money:fromMoney-amount});
      send(target.ws,{type:'transferReceived',from:player.name,amount,money:toMoney+amount});
    } else if (msg.type === 'chat') {
      const now = Date.now(); if (now - ws.lastChatAt < 500) return; ws.lastChatAt = now;
      const text = String(msg.text || '').replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/g, '').trim().slice(0, 240);
      if (text) broadcast({ type: 'chat', id: player.id, name: player.name, text, messageId: String(msg.messageId || '').slice(0, 80) });
    } else if (msg.type === 'alliance:list') {
      sendAllianceList(ws);
    } else if (msg.type === 'alliance:create') {
      const name=String(msg.name||'').replace(/[<>\\u0000-\\u001f]/g,'').trim().slice(0,18);
      if(player.allianceId){send(ws,{type:'allianceResult',ok:false,message:'شما هم‌اکنون عضو یک اتحاد هستید.'});return;}
      if(!name){send(ws,{type:'allianceResult',ok:false,message:'نام اتحاد را وارد کن.'});return;}
      if([...alliances.values()].some(a=>a.name.toLowerCase()===name.toLowerCase())){send(ws,{type:'allianceResult',ok:false,message:'این نام اتحاد قبلاً انتخاب شده است.'});return;}
      const id=crypto.randomUUID();
      const a={id,name,leader:player.id,members:[{id:player.id,clientKey:player.clientKey,name:player.name,online:true}],messages:[]};
      alliances.set(id,a);player.allianceId=id;
      send(ws,{type:'allianceResult',ok:true,message:'اتحاد ساخته شد.'});
      for(const client of wss.clients)if(client.readyState===WebSocket.OPEN)sendAllianceList(client);
    } else if (msg.type === 'alliance:join') {
      const a=alliances.get(String(msg.id||''));
      if(!a){send(ws,{type:'allianceResult',ok:false,message:'این اتحاد دیگر وجود ندارد.'});return;}
      if(player.allianceId){send(ws,{type:'allianceResult',ok:false,message:'ابتدا باید از اتحاد فعلی خارج شوی.'});return;}
      if(a.members.length>=30){send(ws,{type:'allianceResult',ok:false,message:'ظرفیت اتحاد تکمیل است.'});return;}
      a.members.push({id:player.id,clientKey:player.clientKey,name:player.name,online:true});player.allianceId=a.id;
      send(ws,{type:'allianceResult',ok:true,message:'به اتحاد پیوستی.'});
      for(const client of wss.clients)if(client.readyState===WebSocket.OPEN)sendAllianceList(client);
    } else if (msg.type === 'alliance:leave') {
      const a=player.allianceId&&alliances.get(player.allianceId);
      if(a){a.members=a.members.filter(m=>m.clientKey!==player.clientKey);player.allianceId=null;if(!a.members.length)alliances.delete(a.id);else if(a.leader===player.id)a.leader=a.members[0].id;}
      send(ws,{type:'allianceResult',ok:true,message:'از اتحاد خارج شدی.'});
      for(const client of wss.clients)if(client.readyState===WebSocket.OPEN)sendAllianceList(client);
    } else if (msg.type === 'alliance:chat') {
      const a=player.allianceId&&alliances.get(player.allianceId);
      const text=String(msg.text||'').replace(/[\\u0000-\\u001f]/g,'').trim().slice(0,180);
      if(a&&text){a.messages.push({name:player.name,text,at:Date.now()});if(a.messages.length>30)a.messages.shift();
        for(const client of wss.clients){const cp=client.playerId&&players.get(client.playerId);if(cp&&cp.allianceId===a.id)send(client,{type:'allianceChat',name:player.name,text});}
      }
    }
  });
  ws.on('close', () => removePlayer(ws));
  ws.on('error', () => removePlayer(ws));
});
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) { if (!ws.isAlive) { removePlayer(ws); ws.terminate(); continue; } ws.isAlive = false; ws.ping(); }
}, HEARTBEAT_MS);
const updates = setInterval(() => {
  for(const [id,d] of pvpDuels){if(d.expires<Date.now()||!players.has(d.a)||!players.has(d.b))pvpDuels.delete(id);}
  for(const [key,jail] of prisons){if(Date.now()>=jail.until){prisons.delete(key);const id=sessions.get(key),p=id&&players.get(id);if(p){p.x=PRISON.x+10;p.z=PRISON.z+2;p.inCar=false;send(p.ws,{type:'prisonReleased',message:'۵ دقیقه تمام شد؛ آزاد شدی.'});}}}
  broadcast({ type: 'state', players: snapshot() });
}, SNAPSHOT_MS);
server.listen(PORT, '0.0.0.0', () => console.log(`Iran Shahr server listening on ${PORT}`));
function shutdown() { clearInterval(heartbeat); clearInterval(updates); server.close(() => process.exit(0)); }
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);
