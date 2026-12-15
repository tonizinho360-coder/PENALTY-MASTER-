
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const { Pool } = require("pg"); // ALTERADO AQUI - persistência das ligas no Neon PostgreSQL.

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});


// ALTERADO AQUI - V21.06: ligas persistentes centralizadas; não dependem do criador conectado.
const fs = require("fs");
const path = require("path");
// ALTERADO AQUI - o Neon guarda as ligas fora do disco temporário do Render.
const DATABASE_URL = process.env.DATABASE_URL || process.env.NEON_DATABASE_URL;
if (!DATABASE_URL) throw new Error("Configure DATABASE_URL no Render com a connection string PostgreSQL do Neon.");
const db = new Pool({ connectionString: DATABASE_URL, ssl: { rejectUnauthorized: false }, max: 5, idleTimeoutMillis: 30000, connectionTimeoutMillis: 15000 });
const PF_LEAGUE_STORE_PATH = process.env.PF_LEAGUE_STORE_PATH || path.join(process.cwd(), "pf-online-leagues.json");
let pfLeagueStore = { leagues: {} };
try { if (fs.existsSync(PF_LEAGUE_STORE_PATH)) pfLeagueStore = JSON.parse(fs.readFileSync(PF_LEAGUE_STORE_PATH, "utf8")) || pfLeagueStore; } catch (e) { console.error("Falha ao carregar ligas locais antigas:", e.message); }
let pfLeagueSaveQueue = Promise.resolve();
async function initializeNeonLeagueStorage(){
  await db.query("CREATE TABLE IF NOT EXISTS penalty_master_storage (storage_key TEXT PRIMARY KEY, payload JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())");
  const result = await db.query("SELECT payload FROM penalty_master_storage WHERE storage_key=$1", ["pf_leagues"]);
  if (result.rows.length && result.rows[0].payload && typeof result.rows[0].payload === "object") {
    pfLeagueStore = result.rows[0].payload;
  } else {
    // Importa o JSON antigo apenas se ainda não houver ligas gravadas no Neon.
    await db.query("INSERT INTO penalty_master_storage(storage_key,payload) VALUES($1,$2::jsonb) ON CONFLICT(storage_key) DO NOTHING", ["pf_leagues", JSON.stringify(pfLeagueStore)]);
  }
  console.log(`Neon conectado; ${Object.keys(pfLeagueStore.leagues || {}).length} liga(s) carregada(s).`);
}
function pfLeaguePersist(){
  const snapshot = JSON.stringify(pfLeagueStore);
  pfLeagueSaveQueue = pfLeagueSaveQueue.catch(() => {}).then(() => db.query(
    "INSERT INTO penalty_master_storage(storage_key,payload,updated_at) VALUES($1,$2::jsonb,NOW()) ON CONFLICT(storage_key) DO UPDATE SET payload=EXCLUDED.payload,updated_at=NOW()",
    ["pf_leagues", snapshot]
  ));
  return pfLeagueSaveQueue.then(() => true).catch(error => { console.error("Falha ao salvar ligas no Neon:", error.message); return false; });
}
function pfLeagueCode(v){ return String(v||"").trim().toUpperCase().replace(/[^A-Z0-9-]/g,"").slice(0,20); }
function pfLeagueNameKey(v){ return String(v||"").trim().toLocaleLowerCase("pt-BR").normalize("NFD").replace(/[\u0300-\u036f]/g,""); }
function pfLeagueReply(cb,obj){ if(typeof cb==="function")cb(obj); }
function pfLeagueBroadcast(room){ if(!room)return; io.to("pf_league:"+room.code).emit("pf_league_state",room); }
function pfLeagueMakeRounds(room){
  // ALTERADO AQUI - Ida e volta automática para ligas com 2 ou 3 participantes.
  const ps=(room.participants||[]).filter(p=>p.club&&!p.departed);
  const arr=ps.map(p=>({pid:p.pid,club:p.club,player:p.player||"",playerId:p.playerId||"",departed:!!p.departed}));
  const rounds=[];
  if(arr.length<2)return rounds;
  const list=arr.slice();
  if(list.length%2)list.push(null);
  const n=list.length;
  for(let r=0;r<n-1;r++){
    const games=[];
    for(let i=0;i<n/2;i++){
      const a=list[i],b=list[n-1-i];
      if(a&&b)games.push({a:{...a},b:{...b},bye:false});
      else games.push({a:a?{...a}:null,b:b?{...b}:null,bye:true});
    }
    rounds.push(games);
    list.splice(1,0,list.pop());
  }
  if(arr.length<=3){
    const returnRounds=rounds.map(round=>round.map(m=>{
      if(m.bye)return {a:m.b?{...m.b}:null,b:m.a?{...m.a}:null,bye:true};
      return {a:{...m.b},b:{...m.a},bye:false};
    }));
    return rounds.concat(returnRounds);
  }
  return rounds;
}
function pfLeagueNormalize(room){room.participants=room.participants||[];room.results=room.results||{};room.rounds=room.rounds||pfLeagueMakeRounds(room);room.round=Number(room.round)||0;room.matches=room.matches||{};return room;}
function pfLeagueWOsForDeparted(room,pid){ const departing=room.participants.find(p=>p.pid===pid); if(!departing)return; departing.departed=true; departing.player=""; departing.playerId=""; departing.connected=false; (room.rounds||[]).forEach((round,ri)=>round.forEach((m,mi)=>{if(m.result||m.bye)return;const side=m.a&&m.a.pid===pid?"a":m.b&&m.b.pid===pid?"b":null;if(!side)return;const other=side==="a"?m.b:m.a;if(!other||other.departed)return;const key=ri+"-"+mi;room.results[key]={round:ri,match:mi,clubs:[m.a.club,m.b.club],scoreA:side==="a"?0:3,scoreB:side==="b"?0:3,completed:true,wo:true,reason:"W.O. — participante saiu da liga",updatedAt:Date.now()};m.result=room.results[key];m.status="completed";}));room.updatedAt=Date.now();}

app.use(express.json());

const rooms = new Map();
// ALTERADO AQUI - V20.60: resultados e confirmações ficam privados até o fechamento integral da fase.
const tournamentMatchPrivateResults = new Map();
// ALTERADO AQUI - V20.48: temporizadores de tolerância exclusivos das salas do Torneio Online.
const tournamentPresenceTimers = new Map();
const TOURNAMENT_RECONNECT_GRACE_MS = 3 * 60 * 1000;
function tournamentPresenceKey(code, playerId) { return `${code}:${playerId}`; }
function clearTournamentPresenceTimer(code, playerId) {
  const key = tournamentPresenceKey(code, playerId);
  const timer = tournamentPresenceTimers.get(key);
  if (timer) clearTimeout(timer);
  tournamentPresenceTimers.delete(key);
}
function expireTournamentPlayer(code, playerId, reason) {
  const room = rooms.get(code);
  if (!room || room.mode !== "tournament" || !room.tournament) return;
  const index = room.players.findIndex(p => p.playerId === playerId);
  if (index < 0) return;
  const player = room.players[index];
  if (player.connected !== false) return;

  const expirationReason = reason || "Prazo de reconexão encerrado.";
  io.to(player.id).emit("tournament_presence_expired", { code, playerId, reason: expirationReason });
  clearTournamentPresenceTimer(code, playerId);

  // ALTERADO AQUI - V20.76: após o início, preservar o participante e seu vínculo com o confronto.
  // A vaga só é removida por expiração enquanto a sala ainda está aguardando jogadores.
  if (room.tournament.status === "waiting") {
    room.players.splice(index, 1);
    if (room.players.length && room.hostId === player.id) {
      room.hostId = room.players[0].id;
      room.players[0].isHost = true;
    }
    if (!room.players.length) rooms.delete(code);
    else sendRoomUpdate(room);
    broadcastTournamentList();
    io.to(`tournament_observers:${code}`).emit("tournament_player_expired", { code, playerId, reason: expirationReason });
    return;
  }

  // Em torneio iniciado/finalizado, mantém a vaga marcada como desconectada.
  // Isso preserva a identidade usada pelo chaveamento e permite recuperação posterior.
  player.connected = false;
  player.disconnectedAt = player.disconnectedAt || Date.now();
  sendRoomUpdate(room);
  io.to(`tournament_observers:${code}`).emit("tournament_player_expired", { code, playerId, reason: expirationReason });
}
function startTournamentPresenceGrace(room, player, reason) {
  // ALTERADO AQUI - V20.76: tolerância de reconexão também nas fases ready e finished.
  if (!room || room.mode !== "tournament" || !room.tournament || !player) return;
  if (!["waiting", "ready", "finished"].includes(room.tournament.status)) return;
  player.connected = false;
  player.disconnectedAt = Date.now();
  const key = tournamentPresenceKey(room.code, player.playerId);
  clearTournamentPresenceTimer(room.code, player.playerId);
  const timer = setTimeout(() => expireTournamentPlayer(room.code, player.playerId, reason), TOURNAMENT_RECONNECT_GRACE_MS);
  tournamentPresenceTimers.set(key, timer);
}

app.get("/", (req, res) => {
  res.send("PÊNALTI MASTER - Servidor multiplayer online!");
});

app.get("/health", (req, res) => {
  res.json({
    status: "online",
    rooms: rooms.size
  });
});

function generateRoomCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code;

  do {
    code = "";
    for (let i = 0; i < 6; i++) {
      code += chars[Math.floor(Math.random() * chars.length)];
    }
  } while (rooms.has(code));

  return code;
}

function getPublicRoom(room) {
  const result = {
    code: room.code,
    mode: room.mode,
    maxPlayers: room.maxPlayers,
    hostId: room.hostId,
    players: room.players,
    state: room.state
  };

  // ALTERADO AQUI - expõe os dados extras somente nas salas de torneio.
  if (room.mode === "tournament" && room.tournament) {
    result.tournament = room.tournament;
  }

  return result;
}

// ALTERADO AQUI - regras exclusivas do Torneio Multiplayer.
const TOURNAMENT_PHASE_SLOTS = {
  final: 2,
  semi: 4,
  quartas: 8,
  oitavas: 16
};

function tournamentReply(callback, result) {
  if (typeof callback === "function") callback(result);
}

function normalizeTournamentCode(value) {
  // ALTERADO AQUI - aceita o código com ou sem o prefixo PF- e remove espaços/separadores.
  let code = String(value || "").toUpperCase().trim().replace(/[^A-Z0-9]/g, "");
  if (code.startsWith("PF")) code = code.slice(2);
  return code.length === 6 ? `PF-${code}` : `PF-${code}`;
}

function normalizeClub(value) {
  return String(value || "").trim().slice(0, 80);
}

// ALTERADO AQUI - V20.60: monta confrontos oficiais para qualquer fase, preservando o dono humano de cada clube.
function buildTournamentMatchState(room, bracketOrder, phase) {
  const currentPhase = String(phase || room.tournament.phase || "semi");
  const humanByClub = new Map();
  room.players.forEach(player => {
    if (player.club) humanByClub.set(String(player.club).toLocaleLowerCase("pt-BR"), {
      playerId: String(player.playerId),
      name: String(player.name || "Jogador")
    });
  });

  const matches = [];
  for (let index = 0; index < bracketOrder.length; index += 2) {
    const home = bracketOrder[index];
    const away = bracketOrder[index + 1];
    if (!home || !away) continue;
    const homeOwner = humanByClub.get(String(home).toLocaleLowerCase("pt-BR")) || null;
    const awayOwner = humanByClub.get(String(away).toLocaleLowerCase("pt-BR")) || null;
    if (!homeOwner || !awayOwner) throw new Error("Confronto inválido: cada clube precisa pertencer a um jogador humano.");
    // ALTERADO AQUI - V20.73: todo confronto oficial é entre dois jogadores humanos.
    const matchType = "player_vs_player";

    matches.push({
      id: `${currentPhase}-M${matches.length + 1}`,
      phase: currentPhase,
      index: matches.length,
      home,
      away,
      homePlayerId: homeOwner ? homeOwner.playerId : null,
      awayPlayerId: awayOwner ? awayOwner.playerId : null,
      type: matchType,
      status: "pending",
      result: null,
      winner: null,
      createdAt: Date.now()
    });
  }

  return {
    version: 2,
    phase: currentPhase,
    phaseStatus: "in_progress",
    matches,
    completedPhases: [],
    champion: null,
    updatedAt: Date.now()
  };
}

function tournamentPrivateResultKey(code, matchId) {
  return `${code}:${matchId}`;
}

function validTournamentGoals(value) {
  const goals = Number(value);
  return Number.isInteger(goals) && goals >= 0 && goals <= 20 ? goals : null;
}

// Desempate determinístico executado no servidor para placares empatados.
function tournamentTieBreakWinner(match) {
  const seed = `${match.id}|${match.home}|${match.away}|${match.result.homeScore}-${match.result.awayScore}`;
  let hash = 2166136261;
  for (let i = 0; i < seed.length; i++) {
    hash ^= seed.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return (hash >>> 0) % 2 === 0 ? match.home : match.away;
}

// ALTERADO AQUI - V20.73: não existe simulação automática; cada resultado depende dos dois jogadores.

function publishTournamentMatchState(room, completedPhase) {
  const payload = {
    code: room.code,
    matchState: room.tournament.matchState
  };
  io.to(room.code).emit("tournament_match_state_updated", payload);
  io.to(`tournament_observers:${room.code}`).emit("tournament_match_state_updated", payload);
  if (completedPhase) {
    const phasePayload = { code: room.code, completedPhase, matchState: room.tournament.matchState };
    io.to(room.code).emit("tournament_phase_completed", phasePayload);
    io.to(`tournament_observers:${room.code}`).emit("tournament_phase_completed", phasePayload);
  }
}

// Só conclui uma fase quando existe resultado privado para TODOS os confrontos.
// Depois publica a fase inteira e cria a próxima com os vencedores na ordem dos confrontos.
function completeTournamentPhaseIfReady(room) {
  const state = room && room.tournament && room.tournament.matchState;
  if (!state || !Array.isArray(state.matches) || !state.matches.length) return false;
  const privateResults = state.matches.map(match => tournamentMatchPrivateResults.get(tournamentPrivateResultKey(room.code, match.id)));
  // Uma confirmação isolada de P×P ainda não é placar final e nunca pode fechar a fase.
  if (privateResults.some(result => !result || !Number.isInteger(result.homeScore) || !Number.isInteger(result.awayScore))) return false;

  const completedMatches = state.matches.map((match, index) => {
    const result = Object.assign({}, privateResults[index]);
    const winner = result.winner || (result.homeScore > result.awayScore ? match.home
      : result.awayScore > result.homeScore ? match.away : tournamentTieBreakWinner(Object.assign({}, match, { result })));
    return Object.assign({}, match, {
      status: "completed",
      result: {
        homeScore: result.homeScore,
        awayScore: result.awayScore,
        source: result.source || "player_reports",
        completedAt: result.completedAt || Date.now()
      },
      winner
    });
  });

  const completedPhase = {
    phase: state.phase,
    matches: completedMatches,
    completedAt: Date.now()
  };
  const history = (Array.isArray(state.completedPhases) ? state.completedPhases : []).concat([completedPhase]);
  const winners = completedMatches.map(match => match.winner);
  state.phaseStatus = "completed";
  state.matches = completedMatches;
  state.completedPhases = history;
  state.updatedAt = Date.now();
  state.champion = winners.length === 1 ? winners[0] : null;

  state.matches.forEach(match => tournamentMatchPrivateResults.delete(tournamentPrivateResultKey(room.code, match.id)));

  const nextPhaseByCurrent = { oitavas: "quartas", quartas: "semi", semi: "final", final: null };
  const nextPhase = nextPhaseByCurrent[state.phase] || null;
  if (nextPhase && winners.length > 1) {
    const nextState = buildTournamentMatchState(room, winners, nextPhase);
    nextState.completedPhases = history;
    nextState.version = 2;
    room.tournament.matchState = nextState;
    // ALTERADO AQUI - V20.73: a próxima fase contém somente vencedores humanos da fase anterior.
    return (sendRoomUpdate(room), publishTournamentMatchState(room, completedPhase), true);
  }

  state.phaseStatus = "finished";
  state.champion = winners[0] || null;
  room.tournament.status = "finished";
  room.tournament.finishedAt = Date.now();
  room.tournament.champion = state.champion;
  sendRoomUpdate(room);
  publishTournamentMatchState(room, completedPhase);
  broadcastTournamentList();
  return true;
}

function tournamentRoomForSocket(socket, code) {
  const room = rooms.get(normalizeTournamentCode(code));
  if (!room || room.mode !== "tournament") return null;
  if (!room.players.some(player => player.id === socket.id)) return null;
  return room;
}

// ALTERADO AQUI - lista pública e atualizações separadas para participantes e observadores.
function getPublicTournamentList() {
  const now = Date.now();
  // ALTERADO AQUI - remove salas de espera abandonadas; torneios em andamento não expiram por tempo.
  for (const [code, room] of rooms.entries()) {
    if (room.mode !== "tournament" || !room.tournament) continue;
    const createdAt = Number(room.tournament.createdAt || 0);
    if (room.tournament.status === "waiting" && createdAt && now - createdAt > 60 * 60 * 1000) {
      rooms.delete(code);
      io.to(`tournament_observers:${code}`).emit("tournament_room_closed", { code, reason: "A sala antiga expirou por falta de início." });
      continue;
    }
    // ALTERADO AQUI - recupera como encerrado qualquer torneio cujo estado oficial já tenha campeão.
    const officialState = room.tournament.bracketState;
    if (room.tournament.status === "ready" && officialState && String(officialState.champion || "").trim()) {
      room.tournament.status = "finished";
      room.tournament.finishedAt = Number(room.tournament.finishedAt || now);
    }
  }
  return Array.from(rooms.values())
    .filter(room => room.mode === "tournament" && room.tournament && ["waiting", "ready"].includes(room.tournament.status))
    .map(room => ({
      code: room.code,
      hostName: room.players.find(player => player.id === room.hostId)?.name || "Organizador",
      hostClub: room.players.find(player => player.id === room.hostId)?.club || "Clube não definido",
      phase: room.tournament.phase,
      status: room.tournament.status,
      playersCount: room.players.length,
      maxPlayers: room.tournament.humanSlots,
      bracketSlots: room.tournament.bracketSlots,
      createdAt: room.tournament.createdAt
    }));
}

function broadcastTournamentList() {
  io.emit("tournament_rooms_list", getPublicTournamentList());
}

function sendRoomUpdate(room) {
  const publicRoom = getPublicRoom(room);
  io.to(room.code).emit("room_updated", publicRoom);
  // Observadores recebem somente dados da chave/sala; não entram no canal de gameplay.
  if (room.mode === "tournament") {
    io.to(`tournament_observers:${room.code}`).emit("tournament_room_updated", publicRoom);
    broadcastTournamentList();
  }
}

io.on("connection", (socket) => {
  // Persistent online leagues API. Creator privileges are attached to creatorPlayerId, not socket lifetime.
  socket.on("pf_league_create", async (data={}, cb)=>{
    // ALTERADO AQUI - Código é gerado automaticamente se o HTML não enviar um.
    let code=pfLeagueCode(data.code); const name=String(data.name||"").trim().slice(0,40), playerId=String(data.playerId||"").trim(), player=String(data.player||"Jogador").trim().slice(0,24), club=normalizeClub(data.club), slots=Math.max(2,Math.min(20,Number(data.slots)||4));
    if(!code){ do { code=Math.random().toString(36).slice(2,8).toUpperCase(); } while(pfLeagueStore.leagues[code]); }
    if(!name||!playerId||!club)return pfLeagueReply(cb,{ok:false,error:"Preencha nome, jogador e clube."});
    if(pfLeagueStore.leagues[code])return pfLeagueReply(cb,{ok:false,error:"Código já está em uso. Escolha outro."});
    if(Object.values(pfLeagueStore.leagues).some(x=>pfLeagueNameKey(x.name)===pfLeagueNameKey(name)&&!x.removed))return pfLeagueReply(cb,{ok:false,error:"Já existe uma liga com esse nome. Use um nome diferente."});
    const room={code,name,league:String(data.league||"Campeonato"),continent:data.continent||"europe",slots,creatorPlayerId:playerId,creatorName:player,creatorClub:club,createdAt:Date.now(),updatedAt:Date.now(),removed:false,finalized:false,round:0,participants:[{pid:"host",playerId,player,club,connected:true,socketId:socket.id,joinedAt:Date.now()}],results:{},rounds:[],matches:{}};pfLeagueNormalize(room);pfLeagueStore.leagues[code]=room;if(!await pfLeaguePersist()) return pfLeagueReply(cb,{ok:false,error:"Falha ao gravar a liga no banco Neon. Tente novamente."});socket.join("pf_league:"+code);pfLeagueReply(cb,{ok:true,room});pfLeagueBroadcast(room);
  });
  // ALTERADO AQUI - Lista ligas persistidas abertas, sem depender de criador conectado.
  socket.on("pf_league_list_available", (data={}, cb)=>{
    const list=Object.values(pfLeagueStore.leagues).filter(room=>!room.removed&&!room.finalized&&room.participants&&room.participants.length<room.slots)
      .sort((a,b)=>(b.updatedAt||b.createdAt||0)-(a.updatedAt||a.createdAt||0))
      .map(room=>({code:room.code,name:room.name,league:room.league,continent:room.continent,slots:room.slots,participantCount:room.participants.length,participants:room.participants.map(p=>({player:p.player,club:p.club,playerId:p.playerId,departed:!!p.departed})),createdAt:room.createdAt,updatedAt:room.updatedAt}));
    // ALTERADO AQUI - V21.13: compatibilidade com clientes que leem "rooms" e clientes que leem "leagues".
    pfLeagueReply(cb,{ok:true,leagues:list,rooms:list});
  });
  socket.on("pf_league_lookup", (data={}, cb)=>{const code=pfLeagueCode(data.code),room=pfLeagueStore.leagues[code];if(!room||room.removed)return pfLeagueReply(cb,{ok:false,error:"Liga não encontrada."});pfLeagueReply(cb,{ok:true,room:pfLeagueNormalize(room)});});
  socket.on("pf_league_join", async (data={}, cb)=>{const code=pfLeagueCode(data.code),room=pfLeagueStore.leagues[code],playerId=String(data.playerId||"").trim(),player=String(data.player||"Jogador").trim().slice(0,24),club=normalizeClub(data.club);if(!room||room.removed)return pfLeagueReply(cb,{ok:false,error:"Liga não encontrada ou removida."});if(room.finalized)return pfLeagueReply(cb,{ok:false,error:"Liga já finalizada."});if(!playerId||!club)return pfLeagueReply(cb,{ok:false,error:"Selecione seu clube e confirme."});pfLeagueNormalize(room);let part=room.participants.find(p=>p.playerId===playerId&&!p.departed);if(part){part.player=player;part.club=club;part.connected=true;part.socketId=socket.id;}else{if(room.participants.length>=room.slots)return pfLeagueReply(cb,{ok:false,error:"Liga cheia."});if(Object.values(room.results||{}).some(v=>v&&v.completed))return pfLeagueReply(cb,{ok:false,error:"A liga já começou. Não é possível alterar participantes após resultados registrados."});if(room.participants.some(p=>p.club.toLowerCase()===club.toLowerCase()&&!p.departed))return pfLeagueReply(cb,{ok:false,error:"Esse clube já está ocupado."});part={pid:"p"+Math.random().toString(36).slice(2,9),playerId,player,club,connected:true,socketId:socket.id,joinedAt:Date.now()};room.participants.push(part);room.rounds=pfLeagueMakeRounds(room);}room.updatedAt=Date.now();socket.join("pf_league:"+code);if(!await pfLeaguePersist()) return pfLeagueReply(cb,{ok:false,error:"Falha ao gravar a liga no banco Neon. Tente novamente."});pfLeagueReply(cb,{ok:true,room,pid:part.pid});pfLeagueBroadcast(room);});
  socket.on("pf_league_reconnect", async (data={},cb)=>{const room=pfLeagueStore.leagues[pfLeagueCode(data.code)];if(!room||room.removed)return pfLeagueReply(cb,{ok:false,error:"Liga indisponível."});const part=room.participants.find(p=>p.playerId===String(data.playerId||"")&&!p.departed);if(!part)return pfLeagueReply(cb,{ok:false,error:"Você não faz mais parte desta liga."});part.connected=true;part.socketId=socket.id;socket.join("pf_league:"+room.code);room.updatedAt=Date.now();if(!await pfLeaguePersist()) return pfLeagueReply(cb,{ok:false,error:"Falha ao gravar a liga no banco Neon. Tente novamente."});pfLeagueReply(cb,{ok:true,room,pid:part.pid});pfLeagueBroadcast(room);});
  socket.on("pf_league_leave", async (data={},cb)=>{const room=pfLeagueStore.leagues[pfLeagueCode(data.code)];if(!room)return pfLeagueReply(cb,{ok:false,error:"Liga não encontrada."});const part=room.participants.find(p=>p.playerId===String(data.playerId||"")&&!p.departed);if(!part||part.playerId===room.creatorPlayerId)return pfLeagueReply(cb,{ok:false,error:"Criador não pode sair pelo botão de participante."});pfLeagueWOsForDeparted(room,part.pid);part.socketId=null;part.connected=false;room.updatedAt=Date.now();if(!await pfLeaguePersist()) return pfLeagueReply(cb,{ok:false,error:"Falha ao gravar a liga no banco Neon. Tente novamente."});socket.leave("pf_league:"+room.code);pfLeagueReply(cb,{ok:true,room});pfLeagueBroadcast(room);});
  socket.on("pf_league_update", async (data={},cb)=>{const room=pfLeagueStore.leagues[pfLeagueCode(data.code)];if(!room||room.removed)return pfLeagueReply(cb,{ok:false,error:"Liga indisponível."});const actor=String(data.playerId||"");if(actor!==room.creatorPlayerId&&!room.participants.some(p=>p.playerId===actor&&!p.departed))return pfLeagueReply(cb,{ok:false,error:"Sem autorização."});const patch=data.patch||{};if(patch.results&&typeof patch.results==="object")room.results=patch.results;if(Array.isArray(patch.rounds))room.rounds=patch.rounds;if(Number.isInteger(patch.round))room.round=patch.round;if(patch.matchSession!==undefined)room.matchSession=patch.matchSession;// A finalização oficial só pode ocorrer pelo evento pf_league_finalize, que valida partidas e gera estatísticas.
room.updatedAt=Date.now();if(!await pfLeaguePersist()) return pfLeagueReply(cb,{ok:false,error:"Falha ao gravar a liga no banco Neon. Tente novamente."});pfLeagueReply(cb,{ok:true,room});pfLeagueBroadcast(room);});
  socket.on("pf_league_finalize", async (data={},cb)=>{
    const room=pfLeagueStore.leagues[pfLeagueCode(data.code)];
    if(!room||room.removed)return pfLeagueReply(cb,{ok:false,error:"Liga não encontrada ou removida."});
    if(String(data.playerId)!==room.creatorPlayerId)return pfLeagueReply(cb,{ok:false,error:"Somente o criador pode finalizar."});
    if(room.finalized)return pfLeagueReply(cb,{ok:true,room,alreadyFinalized:true});
    const rounds=room.rounds||[];
    const all=(room.participants||[]).filter(p=>p&&p.playerId&&!p.departed).length>=2&&rounds.length>0&&rounds.every((r,ri)=>r.every((m,mi)=>m.bye||!!(m.a&&m.b&&(m.result||room.results[String(ri)+"-"+String(mi)])&&(m.result||room.results[String(ri)+"-"+String(mi)]).completed)));
    if(!all)return pfLeagueReply(cb,{ok:false,error:"Ainda existem partidas pendentes."});
    const stats={};
    (room.participants||[]).filter(p=>p.playerId).forEach(p=>stats[p.playerId]={playerId:p.playerId,player:p.player||"Jogador",club:p.club||"",points:0,matches:0,wins:0,draws:0,losses:0,goalsFor:0,goalsAgainst:0,goalDifference:0});
    // Cada confronto é contabilizado uma única vez. Resultados guardados diretamente
    // na rodada também são recuperados caso o mapa room.results esteja incompleto.
    const completedByMatch=new Map();
    Object.entries(room.results||{}).forEach(([key,result])=>{if(result&&result.completed)completedByMatch.set(String(key),result);});
    rounds.forEach((round,ri)=>(round||[]).forEach((match,mi)=>{
      const key=String(ri)+"-"+String(mi),result=(match&&match.result)||completedByMatch.get(key);
      if(result&&result.completed&&!completedByMatch.has(key))completedByMatch.set(key,result);
    }));
    const participantForClub=club=>(room.participants||[]).find(p=>String(p.club||"").trim().toLocaleLowerCase("pt-BR")===String(club||"").trim().toLocaleLowerCase("pt-BR"));
    completedByMatch.forEach(result=>{
      if(!result||!Array.isArray(result.clubs))return;
      const a=participantForClub(result.clubs[0]),b=participantForClub(result.clubs[1]);
      const x=a&&stats[a.playerId],y=b&&stats[b.playerId];if(!x||!y)return;
      const ga=Math.max(0,Number(result.scoreA)||0),gb=Math.max(0,Number(result.scoreB)||0);
      x.matches++;y.matches++;x.goalsFor+=ga;x.goalsAgainst+=gb;y.goalsFor+=gb;y.goalsAgainst+=ga;
      if(ga>gb){x.wins++;x.points+=3;y.losses++;}else if(gb>ga){y.wins++;y.points+=3;x.losses++;}else{x.draws++;y.draws++;x.points++;y.points++;}
    });
    Object.values(stats).forEach(x=>x.goalDifference=x.goalsFor-x.goalsAgainst);
    const ranking=Object.values(stats).sort((a,b)=>b.points-a.points||b.wins-a.wins||b.goalDifference-a.goalDifference||b.goalsFor-a.goalsFor);
    ranking.forEach((x,i)=>{x.position=i+1;x.champion=i===0;});
    room.finalizedStats=stats;room.finalized=true;room.finalizedAt=Date.now();room.updatedAt=Date.now();
    if(!await pfLeaguePersist())return pfLeagueReply(cb,{ok:false,error:"Falha ao gravar a liga no banco Neon. Tente novamente."});
    pfLeagueReply(cb,{ok:true,room});pfLeagueBroadcast(room);
  });
  socket.on("pf_league_remove", async (data={},cb)=>{const room=pfLeagueStore.leagues[pfLeagueCode(data.code)];if(!room)return pfLeagueReply(cb,{ok:false,error:"Liga não encontrada."});if(String(data.playerId)!==room.creatorPlayerId)return pfLeagueReply(cb,{ok:false,error:"Somente o criador pode remover."});room.removed=true;room.removedAt=Date.now();room.updatedAt=Date.now();if(!await pfLeaguePersist()) return pfLeagueReply(cb,{ok:false,error:"Falha ao gravar a liga no banco Neon. Tente novamente."});io.to("pf_league:"+room.code).emit("pf_league_removed",{code:room.code});pfLeagueReply(cb,{ok:true});});
  socket.on("pf_league_match_request",async (data={},cb)=>{
    const room=pfLeagueStore.leagues[pfLeagueCode(data.code)];
    if(!room||room.removed||room.finalized)return pfLeagueReply(cb,{ok:false,error:"Liga indisponível."});
    const ri=Number(data.round),mi=Number(data.match);
    if(!Number.isInteger(ri)||!Number.isInteger(mi)||ri<0||mi<0)return pfLeagueReply(cb,{ok:false,error:"Rodada ou partida inválida."});

    // ALTERADO AQUI - Usa sempre o calendário oficial persistido, com ida e volta para 2 ou 3 participantes.
    const active=(room.participants||[]).filter(p=>p&&p.club&&!p.departed);
    const canonicalRounds=pfLeagueMakeRounds(room);
    if(!Array.isArray(room.rounds)||room.rounds.length!==canonicalRounds.length){
      room.rounds=canonicalRounds;
    }else{
      // Confere os clubes e a ordem de cada confronto; corrige calendários antigos/incompatíveis.
      const mismatch=canonicalRounds.some((round,r)=>round.some((match,i)=>{
        const current=room.rounds[r]&&room.rounds[r][i];
        return !current||String(current.a&&current.a.pid||'')!==String(match.a&&match.a.pid||'')||
          String(current.b&&current.b.pid||'')!==String(match.b&&match.b.pid||'');
      }));
      if(mismatch)room.rounds=canonicalRounds;
    }
    // Reaplica resultados pelo índice oficial da rodada/partida.
    Object.entries(room.results||{}).forEach(([key,result])=>{
      const parts=key.split('-').map(Number),r=parts[0],i=parts[1];
      if(Number.isInteger(r)&&Number.isInteger(i)&&room.rounds[r]&&room.rounds[r][i]&&result&&result.completed){
        room.rounds[r][i].result=result;
        room.rounds[r][i].status="completed";
      }
    });
    const m=room.rounds?.[ri]?.[mi];
    if(!m||!m.a||!m.b||m.bye)return pfLeagueReply(cb,{ok:false,error:"Confronto não encontrado nesta rodada."});
    const existingResult=room.results&&room.results[ri+"-"+mi];
    if((existingResult&&existingResult.completed)||m.result)return pfLeagueReply(cb,{ok:false,error:"Esta partida já foi concluída."});
    const player=active.find(p=>p.playerId===String(data.playerId));
    if(!player||![m.a.pid,m.b.pid].includes(player.pid))return pfLeagueReply(cb,{ok:false,error:"Você não participa deste confronto."});

    let session=room.matchSession;
    if(session&&(session.round!==ri||session.match!==mi)){
      return pfLeagueReply(cb,{ok:false,error:"Outra partida desta liga já está em andamento."});
    }
    if(!session){
      session={id:"lm"+Date.now()+"-"+Math.random().toString(36).slice(2,7),round:ri,match:mi,pids:[m.a.pid,m.b.pid],clubs:[m.a.club,m.b.club],ready:[],phase:"waiting",createdAt:Date.now()};
      room.matchSession=session;
    }
    room.updatedAt=Date.now();
    if(!await pfLeaguePersist())return pfLeagueReply(cb,{ok:false,error:"Falha ao gravar a liga no banco Neon. Tente novamente."});
    pfLeagueReply(cb,{ok:true,session,room});
    pfLeagueBroadcast(room);
  });
  socket.on("pf_league_match_ready",async (data={},cb)=>{const room=pfLeagueStore.leagues[pfLeagueCode(data.code)],s=room&&room.matchSession;if(!s||s.id!==data.sessionId)return pfLeagueReply(cb,{ok:false,error:"Sessão inválida."});const part=room.participants.find(p=>p.playerId===String(data.playerId)&&!p.departed);if(!part||!s.pids.includes(part.pid))return pfLeagueReply(cb,{ok:false,error:"Jogador não pertence ao confronto."});if(!s.ready.includes(part.pid))s.ready.push(part.pid);if(s.pids.length===2&&s.pids.every(pid=>s.ready.includes(pid))){s.phase="countdown";s.startAt=Date.now()+5000;}room.updatedAt=Date.now();if(!await pfLeaguePersist()) return pfLeagueReply(cb,{ok:false,error:"Falha ao gravar a liga no banco Neon. Tente novamente."});pfLeagueReply(cb,{ok:true,session:s});pfLeagueBroadcast(room);if(s.phase==="countdown")io.to("pf_league:"+room.code).emit("pf_league_match_start",{code:room.code,session:s});});
  // ALTERADO AQUI - V21.14: retransmissão do protocolo de gameplay da Liga pelo Socket.IO central, sem PeerJS.
  socket.on("pf_league_game_packet",(data={},cb)=>{const code=pfLeagueCode(data.code),room=pfLeagueStore.leagues[code],session=room&&room.matchSession;if(!room||room.removed||room.finalized||!session||session.id!==String(data.sessionId||""))return pfLeagueReply(cb,{ok:false,error:"Sessão de partida indisponível."});const part=room.participants.find(p=>p.playerId===String(data.playerId||"")&&!p.departed);if(!part||!session.pids.includes(part.pid)||part.socketId!==socket.id)return pfLeagueReply(cb,{ok:false,error:"Conexão não autorizada para esta partida."});let payload=data.payload;if(typeof payload==="string"){try{payload=JSON.parse(payload)}catch(e){return pfLeagueReply(cb,{ok:false,error:"Pacote de jogo inválido."});}}if(!payload||typeof payload!=="object"||Array.isArray(payload)||JSON.stringify(payload).length>20000)return pfLeagueReply(cb,{ok:false,error:"Pacote de jogo inválido ou muito grande."});const otherPid=session.pids.find(pid=>pid!==part.pid),other=room.participants.find(p=>p.pid===otherPid&&!p.departed);if(!other||!other.socketId)return pfLeagueReply(cb,{ok:false,error:"O adversário não está conectado."});io.to(other.socketId).emit("pf_league_game_packet",{code,sessionId:session.id,fromPid:part.pid,payload});pfLeagueReply(cb,{ok:true});});
  socket.on("pf_league_result",async (data={},cb)=>{
    const room=pfLeagueStore.leagues[pfLeagueCode(data.code)];
    if(!room||room.removed)return pfLeagueReply(cb,{ok:false,error:"Liga indisponível."});
    const ri=Number(data.round),mi=Number(data.match),a=Number(data.scoreA),b=Number(data.scoreB);
    if(!Number.isInteger(ri)||!Number.isInteger(mi)||ri<0||mi<0||!Number.isInteger(a)||!Number.isInteger(b)||a<0||b<0)
      return pfLeagueReply(cb,{ok:false,error:"Dados do resultado inválidos."});

    // ALTERADO AQUI - Confere o confronto na tabela oficial antes de registrar o placar.
    const canonicalRounds=pfLeagueMakeRounds(room);
    if(!Array.isArray(room.rounds)||room.rounds.length!==canonicalRounds.length)room.rounds=canonicalRounds;
    else{
      const mismatch=canonicalRounds.some((round,r)=>round.some((match,i)=>{
        const current=room.rounds[r]&&room.rounds[r][i];
        return !current||String(current.a&&current.a.pid||'')!==String(match.a&&match.a.pid||'')||
          String(current.b&&current.b.pid||'')!==String(match.b&&match.b.pid||'');
      }));
      if(mismatch)room.rounds=canonicalRounds;
    }
    const m=room.rounds?.[ri]?.[mi];
    if(!m||!m.a||!m.b||m.bye)return pfLeagueReply(cb,{ok:false,error:"Confronto inválido na tabela oficial."});
    const key=ri+"-"+mi;
    const saved=room.results&&room.results[key];
    if(saved&&saved.completed){
      if(Number(saved.scoreA)===a&&Number(saved.scoreB)===b&&Array.isArray(saved.clubs)&&saved.clubs[0]===m.a.club&&saved.clubs[1]===m.b.club){
        return pfLeagueReply(cb,{ok:true,room,result:saved,alreadyRecorded:true});
      }
      return pfLeagueReply(cb,{ok:false,error:"Esta partida já possui outro resultado registrado."});
    }
    const part=room.participants.find(p=>p.playerId===String(data.playerId)&&!p.departed);
    const session=room.matchSession;
    if(!part||!session||session.id!==String(data.sessionId||"")||session.pids[0]!==part.pid||session.round!==ri||session.match!==mi||
      session.pids[0]!==m.a.pid||session.pids[1]!==m.b.pid)
      return pfLeagueReply(cb,{ok:false,error:"Sessão ou autoridade do resultado inválida."});

    const result={round:ri,match:mi,clubs:[m.a.club,m.b.club],scoreA:a,scoreB:b,completed:true,updatedAt:Date.now()};
    room.results=room.results||{};
    room.results[key]=result;
    m.result=result;m.status="completed";
    room.matchSession=null;
    room.round=ri;
    room.updatedAt=Date.now();
    if(!await pfLeaguePersist())return pfLeagueReply(cb,{ok:false,error:"Falha ao gravar a liga no banco Neon. Tente novamente."});
    pfLeagueReply(cb,{ok:true,room,result});
    pfLeagueBroadcast(room);
  });
  socket.on("pf_league_disconnect",(data={})=>{const room=pfLeagueStore.leagues[pfLeagueCode(data.code)];if(!room)return;const p=room.participants.find(x=>x.socketId===socket.id);if(p){p.connected=false;p.socketId=null;room.updatedAt=Date.now();pfLeaguePersist();pfLeagueBroadcast(room);}});

  console.log("Jogador conectado:", socket.id);

  socket.on("create_room", (data = {}, callback) => {
    const mode = ["1v1", "tournament", "master_league"].includes(data.mode)
      ? data.mode
      : "1v1";

    const maxPlayers = Math.min(
      16,
      Math.max(2, Number(data.maxPlayers) || 2)
    );

    const code = generateRoomCode();

    const player = {
      id: socket.id,
      playerId: String(data.playerId || socket.id),
      name: String(data.playerName || "Jogador").slice(0, 24),
      isHost: true
    };

    const room = {
      code,
      mode,
      maxPlayers,
      hostId: socket.id,
      players: [player],
      state: null
    };

    rooms.set(code, room);
    socket.join(code);

    const result = {
      success: true,
      room: getPublicRoom(room)
    };

    if (typeof callback === "function") callback(result);

    socket.emit("room_created", result.room);
    console.log("Sala criada:", code, mode);
  });

  socket.on("join_room", (data = {}, callback) => {
    const code = String(data.code || "").toUpperCase().trim();
    const room = rooms.get(code);

    if (!room) {
      if (typeof callback === "function") {
        callback({ success: false, error: "Sala não encontrada." });
      }
      return;
    }

    if (room.players.length >= room.maxPlayers) {
      if (typeof callback === "function") {
        callback({ success: false, error: "Sala cheia." });
      }
      return;
    }

    if (room.players.some(p => p.playerId === String(data.playerId || ""))) {
      if (typeof callback === "function") {
        callback({ success: false, error: "Jogador já está na sala." });
      }
      return;
    }

    const player = {
      id: socket.id,
      playerId: String(data.playerId || socket.id),
      name: String(data.playerName || "Jogador").slice(0, 24),
      isHost: false
    };

    room.players.push(player);
    socket.join(code);

    const result = {
      success: true,
      room: getPublicRoom(room)
    };

    if (typeof callback === "function") callback(result);

    socket.emit("room_joined", result.room);
    sendRoomUpdate(room);

    console.log("Jogador entrou na sala:", code);
  });

  // ALTERADO AQUI - criação de sala exclusiva do Torneio Multiplayer.
  socket.on("tournament_create_room", (data = {}, callback) => {
    const code = normalizeTournamentCode(data.code);
    const creatorPlayerId = String(data.playerId || socket.id);
    // ALTERADO AQUI - ao criar um novo torneio, remove as salas antigas ainda aguardando do mesmo criador.
    for (const [oldCode, oldRoom] of rooms.entries()) {
      if (oldRoom.mode === "tournament" && oldRoom.tournament &&
          oldRoom.tournament.status === "waiting" &&
          oldRoom.players.some(player => player.isHost && player.playerId === creatorPlayerId)) {
        rooms.delete(oldCode);
        io.to(`tournament_observers:${oldCode}`).emit("tournament_room_closed", {
          code: oldCode,
          reason: "O organizador criou um novo torneio."
        });
      }
    }
    const phase = String(data.phase || "").toLowerCase();
    const bracketSlots = TOURNAMENT_PHASE_SLOTS[phase];
    const humanSlots = Number(data.participants);
    const hostClub = normalizeClub(data.club);
    const requestedBots = Array.isArray(data.botClubs) ? data.botClubs.filter(Boolean) : [];

    if (!/^PF-[A-Z0-9]{6}$/.test(code)) {
      return tournamentReply(callback, { success: false, error: "Código de sala inválido." });
    }
    if (rooms.has(code)) {
      return tournamentReply(callback, { success: false, error: "Este código já está em uso. Gere outro." });
    }
    if (!bracketSlots || ![2, 4, 8, 16].includes(humanSlots) || humanSlots !== bracketSlots) {
      return tournamentReply(callback, { success: false, error: "Esta fase exige que todas as vagas sejam preenchidas por jogadores humanos." });
    }
    if (requestedBots.length) {
      return tournamentReply(callback, { success: false, error: "Clubes BOT foram removidos do Torneio Online. Todas as vagas são humanas." });
    }
    if (!hostClub) {
      return tournamentReply(callback, { success: false, error: "Selecione seu clube antes de criar a sala." });
    }
    const allClubs = [hostClub];

    const player = {
      id: socket.id,
      playerId: String(data.playerId || socket.id),
      name: String(data.playerName || "Jogador").slice(0, 24),
      club: hostClub,
      connected: true,
      isHost: true
    };

    const room = {
      code,
      mode: "tournament",
      maxPlayers: humanSlots,
      hostId: socket.id,
      players: [player],
      state: null,
      observers: new Set(),
      tournament: {
        phase,
        bracketSlots,
        humanSlots,
        status: "waiting",
        createdAt: Date.now()
      }
    };

    rooms.set(code, room);
    socket.join(code);

    const result = { success: true, room: getPublicRoom(room) };
    tournamentReply(callback, result);
    socket.emit("tournament_room_created", result.room);
    sendRoomUpdate(room);
    broadcastTournamentList();
    console.log("Sala de torneio criada:", code, phase, humanSlots);
  });

  // ALTERADO AQUI - entrada em sala de torneio por código PF-XXXXXX.
  socket.on("tournament_join_room", (data = {}, callback) => {
    const code = normalizeTournamentCode(data.code);
    const room = rooms.get(code);

    if (!room || room.mode !== "tournament") {
      return tournamentReply(callback, { success: false, error: "Sala de torneio não encontrada." });
    }
    if (room.tournament.status !== "waiting") {
      return tournamentReply(callback, { success: false, error: "Este torneio já foi iniciado." });
    }
    const playerId = String(data.playerId || socket.id);
    const existingPlayer = room.players.find(player => player.playerId === playerId);
    if (existingPlayer) {
      // ALTERADO AQUI - permite retomar o mesmo perfil se o socket anterior já caiu.
      const oldSocketConnected = io.sockets.sockets.has(existingPlayer.id);
      if (oldSocketConnected) {
        return tournamentReply(callback, { success: false, error: "Este perfil já está conectado a este torneio." });
      }
      const previousSocketId = existingPlayer.id;
      existingPlayer.id = socket.id;
      existingPlayer.connected = true;
      clearTournamentPresenceTimer(code, playerId);
      delete existingPlayer.disconnectedAt;
      if (room.hostId === previousSocketId) room.hostId = socket.id;
      existingPlayer.name = String(data.playerName || existingPlayer.name || "Jogador").slice(0, 24);
      socket.join(code);
      const resumed = { success: true, room: getPublicRoom(room), reconnected: true };
      tournamentReply(callback, resumed);
      socket.emit("tournament_room_joined", resumed.room);
      sendRoomUpdate(room);
      console.log("Participante reconectado ao torneio:", code, existingPlayer.name);
      return;
    }

    if (room.players.length >= room.maxPlayers) {
      return tournamentReply(callback, { success: false, error: "Todas as vagas de participantes já foram preenchidas." });
    }

    const player = {
      id: socket.id,
      playerId,
      name: String(data.playerName || "Jogador").slice(0, 24),
      club: "",
      connected: true,
      isHost: false
    };

    room.players.push(player);
    socket.join(code);

    const result = { success: true, room: getPublicRoom(room) };
    tournamentReply(callback, result);
    socket.emit("tournament_room_joined", result.room);
    sendRoomUpdate(room);
    console.log("Participante entrou no torneio:", code, player.name);
  });

  // ALTERADO AQUI - V20.75: recuperação da sala pelo playerId sem bloquear quem reconecta após o início.
  socket.on("tournament_sync_state", (data = {}, callback) => {
    const code = normalizeTournamentCode(data.code);
    const room = rooms.get(code);
    const playerId = String(data.playerId || "");
    const player = room && room.mode === "tournament" && room.players.find(item => item.playerId === playerId);
    if (!room || !player) return tournamentReply(callback, { success: false, error: "Participante ou torneio não encontrado. Entre novamente pelo código da sala." });
    const previousSocketId = player.id;
    if (previousSocketId !== socket.id) {
      const previousSocket = io.sockets.sockets.get(previousSocketId);
      if (previousSocket && previousSocket.id !== socket.id) previousSocket.leave(room.code);
      player.id = socket.id;
      player.connected = true;
      delete player.disconnectedAt;
      if (player.isHost) room.hostId = socket.id;
      clearTournamentPresenceTimer(code, playerId);
      socket.join(room.code);
    }
    const syncedRoom = getPublicRoom(room);
    tournamentReply(callback, { success: true, room: syncedRoom, revision: Number(room.tournament.syncRevision || 0) });
    if (["ready", "finished"].includes(room.tournament.status)) {
      const payload = { code: room.code, revision: Number(room.tournament.syncRevision || 1), status: room.tournament.status, room: syncedRoom };
      socket.emit("tournament_state", payload);
    } else {
      sendRoomUpdate(room);
    }
  });

  // ALTERADO AQUI - lista torneios aguardando participantes para a tela ENTRAR NO TORNEIO.
  socket.on("tournament_list_rooms", (callback) => {
    const list = getPublicTournamentList();
    tournamentReply(callback, { success: true, rooms: list });
    socket.emit("tournament_rooms_list", list);
  });

  // ALTERADO AQUI - observador acompanha somente a sala/chave, sem ocupar vaga de jogador.
  socket.on("tournament_observe_room", (data = {}, callback) => {
    const code = normalizeTournamentCode(data.code);
    const room = rooms.get(code);
    if (!room || room.mode !== "tournament" || !room.tournament || !["waiting", "ready"].includes(room.tournament.status)) {
      return tournamentReply(callback, { success: false, error: "Torneio não encontrado ou já encerrado." });
    }
    const observerChannel = `tournament_observers:${room.code}`;
    socket.join(observerChannel);
    room.observers = room.observers || new Set();
    room.observers.add(socket.id);
    const result = { success: true, room: getPublicRoom(room), observing: true };
    tournamentReply(callback, result);
    socket.emit("tournament_observe_joined", result);
  });

  // ALTERADO AQUI - saída explícita do modo observador.
  socket.on("tournament_stop_observing", (data = {}) => {
    const code = normalizeTournamentCode(data.code);
    const room = rooms.get(code);
    socket.leave(`tournament_observers:${code}`);
    if (room && room.observers) room.observers.delete(socket.id);
  });

  // ALTERADO AQUI - V20.48: presença e tolerância de 3 minutos somente na sala de espera do Torneio Online.
  socket.on("tournament_presence", (data = {}, callback) => {
    const code = normalizeTournamentCode(data.code);
    const room = rooms.get(code);
    const player = room && room.mode === "tournament" && room.players.find(p => p.playerId === String(data.playerId || "") && p.id === socket.id);
    if (!room || !player || room.tournament.status !== "waiting") {
      return tournamentReply(callback, { success: false, error: "Presença não aplicável a esta sala." });
    }
    if (data.state === "background") {
      startTournamentPresenceGrace(room, player, "O participante não retornou em até 3 minutos.");
    } else {
      clearTournamentPresenceTimer(code, player.playerId);
      player.connected = true;
      delete player.disconnectedAt;
    }
    sendRoomUpdate(room);
    tournamentReply(callback, { success: true, room: getPublicRoom(room) });
  });

  // ALTERADO AQUI - V20.48: inatividade confirmada no aparelho encerra a vaga imediatamente.
  socket.on("tournament_leave_inactive", (data = {}, callback) => {
    const code = normalizeTournamentCode(data.code);
    const room = rooms.get(code);
    if (!room || room.mode !== "tournament" || room.tournament.status !== "waiting") {
      return tournamentReply(callback, { success: false, error: "A sala não está aguardando participantes." });
    }
    const index = room.players.findIndex(p => p.id === socket.id && p.playerId === String(data.playerId || ""));
    if (index < 0) return tournamentReply(callback, { success: false, error: "Participante não encontrado." });
    const player = room.players[index];
    clearTournamentPresenceTimer(code, player.playerId);
    room.players.splice(index, 1);
    const wasHost = room.hostId === socket.id;
    if (wasHost && room.players.length) { room.hostId = room.players[0].id; room.players[0].isHost = true; }
    if (!room.players.length) rooms.delete(code);
    else sendRoomUpdate(room);
    broadcastTournamentList();
    tournamentReply(callback, { success: true });
  });

  // ALTERADO AQUI - participante escolhe/atualiza seu clube na sala.
  socket.on("tournament_select_club", (data = {}, callback) => {
    const room = tournamentRoomForSocket(socket, data.code);
    if (!room || room.tournament.status !== "waiting") {
      return tournamentReply(callback, { success: false, error: "Sala indisponível para alterar o clube." });
    }

    const player = room.players.find(item => item.id === socket.id);
    const club = normalizeClub(data.club);
    if (!club) {
      return tournamentReply(callback, { success: false, error: "Selecione um clube válido." });
    }

    const reservedClubs = room.players.filter(item => item.id !== socket.id)
      .map(item => item.club).filter(Boolean).map(value => value.toLowerCase());

    if (reservedClubs.includes(club.toLowerCase())) {
      return tournamentReply(callback, { success: false, error: "Este clube já foi escolhido por outro participante." });
    }

    player.club = club;
    tournamentReply(callback, { success: true, room: getPublicRoom(room) });
    sendRoomUpdate(room);
  });

  // ALTERADO AQUI - início somente quando humanos e clubes estão confirmados.
  socket.on("tournament_start", (data = {}, callback) => {
    // ALTERADO AQUI - Recupera a autoria pelo ID persistente do criador quando o navegador reconecta com um novo Socket ID.
    const code = normalizeTournamentCode(data.code);
    const room = rooms.get(code);
    const playerId = String(data.playerId || "");
    const hostPlayer = room && room.mode === "tournament" && room.players.find(player => player.playerId === playerId && player.isHost);
    if (room && hostPlayer && room.hostId !== socket.id) {
      const previousSocketId = hostPlayer.id;
      const previousSocket = io.sockets.sockets.get(previousSocketId);
      if (previousSocket && previousSocket.id !== socket.id) previousSocket.leave(room.code);
      hostPlayer.id = socket.id;
      hostPlayer.connected = true;
      room.hostId = socket.id;
      socket.join(room.code);
    }
    if (!room || room.mode !== "tournament" || room.hostId !== socket.id) {
      return tournamentReply(callback, { success: false, error: "Somente o criador pode iniciar o torneio. Reconecte-se à sala e tente novamente." });
    }
    // ALTERADO AQUI - V20.75: início idempotente; repetição do pedido devolve o estado oficial já gravado.
    if (room.tournament.status === "ready" || room.tournament.status === "finished") {
      const currentRoom = getPublicRoom(room);
      return tournamentReply(callback, { success: true, room: currentRoom, alreadyStarted: true, revision: Number(room.tournament.syncRevision || 1) });
    }
    if (room.tournament.status !== "waiting") {
      return tournamentReply(callback, { success: false, error: "Estado do torneio inválido para iniciar." });
    }
    if (room.players.length !== room.tournament.humanSlots || room.players.some(player => player.connected === false)) {
      return tournamentReply(callback, { success: false, error: "Ainda faltam participantes conectados para preencher a sala." });
    }
    if (room.players.some(player => !player.club)) {
      return tournamentReply(callback, { success: false, error: "Todos os participantes precisam escolher um clube." });
    }

    const selectedClubs = room.players.map(player => player.club);
    if (selectedClubs.length !== room.tournament.bracketSlots ||
        selectedClubs.some(club => !club) ||
        new Set(selectedClubs.map(club => club.toLowerCase())).size !== selectedClubs.length) {
      return tournamentReply(callback, { success: false, error: "A lista de jogadores/clubes humanos está incompleta ou contém repetidos." });
    }

    // ALTERADO AQUI - recebe e valida um único sorteio aleatório feito pelo criador; todos os celulares recebem a mesma ordem.
    const submittedOrder = Array.isArray(data.bracketOrder) ? data.bracketOrder.map(normalizeClub) : [];
    const expectedKeys = selectedClubs.map(club => club.toLocaleLowerCase("pt-BR")).sort();
    const submittedKeys = submittedOrder.map(club => club.toLocaleLowerCase("pt-BR")).sort();
    if (submittedOrder.length !== room.tournament.bracketSlots || expectedKeys.some((club, index) => club !== submittedKeys[index])) {
      return tournamentReply(callback, { success: false, error: "O sorteio recebido está incompleto ou contém clubes inválidos." });
    }
    room.tournament.bracketOrder = submittedOrder;
    // ALTERADO AQUI - V20.73: o servidor registra exclusivamente confrontos PLAYER × PLAYER.
    room.tournament.matchState = buildTournamentMatchState(room, submittedOrder, room.tournament.phase);

    room.tournament.status = "ready";
    room.tournament.startedAt = Date.now();
    room.tournament.syncRevision = Number(room.tournament.syncRevision || 0) + 1;
    room.players.forEach(player => clearTournamentPresenceTimer(room.code, player.playerId));
    // ALTERADO AQUI - V20.75: ACK único primeiro; o estado oficial é enviado em seguida por um único evento.
    const startedRoom = getPublicRoom(room);
    const revision = room.tournament.syncRevision;
    tournamentReply(callback, { success: true, room: startedRoom, alreadyStarted: false, revision });
    setImmediate(() => {
      const current = rooms.get(room.code);
      if (current !== room || !current.tournament || current.tournament.status !== "ready" || Number(current.tournament.syncRevision) !== revision) return;
      const payload = { code: room.code, revision, status: room.tournament.status, room: getPublicRoom(room) };
      io.to(room.code).emit("tournament_state", payload);
      io.to(`tournament_observers:${room.code}`).emit("tournament_state", payload);
      broadcastTournamentList();
      try {
        publishTournamentMatchState(room);
        completeTournamentPhaseIfReady(room);
      } catch (error) {
        console.error("Falha ao publicar o estado inicial do torneio:", room.code, error);
        // O estado READY permanece oficial e pode ser recuperado por tournament_sync_state.
      }
    });
    console.log("Torneio pronto para chaveamento:", room.code, "revisão:", revision);
  });

  // ALTERADO AQUI - V20.60: recebe resultados por confronto e valida a titularidade do clube.
  socket.on("tournament_match_result_submit", (data = {}, callback) => {
    const room = tournamentRoomForSocket(socket, data.code);
    if (!room || room.tournament.status !== "ready") {
      return tournamentReply(callback, { success: false, error: "Torneio indisponível para registrar resultado." });
    }
    const state = room.tournament.matchState;
    const matchId = String(data.matchId || "");
    const match = state && Array.isArray(state.matches) ? state.matches.find(item => item.id === matchId) : null;
    if (!match || match.status !== "pending") {
      return tournamentReply(callback, { success: false, error: "Confronto não encontrado, já encerrado ou fora da fase atual." });
    }
    const player = room.players.find(item => item.id === socket.id);
    if (!player) return tournamentReply(callback, { success: false, error: "Participante não identificado nesta sala." });
    const playerId = String(player.playerId);
    const isHome = match.homePlayerId && playerId === String(match.homePlayerId);
    const isAway = match.awayPlayerId && playerId === String(match.awayPlayerId);
    if (!isHome && !isAway) {
      return tournamentReply(callback, { success: false, error: "Você não é responsável por nenhum clube deste confronto." });
    }

    const key = tournamentPrivateResultKey(room.code, match.id);
    let privateResult = tournamentMatchPrivateResults.get(key);
    if (match.type === "player_vs_player") {
      const goalsFor = validTournamentGoals(data.goalsFor);
      if (goalsFor === null) return tournamentReply(callback, { success: false, error: "Informe um número válido de gols (0 a 20)." });
      if (!privateResult || !privateResult.submissions) privateResult = { submissions: {}, source: "player_reports" };
      privateResult.submissions[playerId] = goalsFor;
      const homeGoals = privateResult.submissions[String(match.homePlayerId)];
      const awayGoals = privateResult.submissions[String(match.awayPlayerId)];
      if (homeGoals !== undefined && awayGoals !== undefined) {
        privateResult.homeScore = homeGoals;
        privateResult.awayScore = awayGoals;
        privateResult.source = "both_players_reported";
        privateResult.completedAt = Date.now();
        privateResult.winner = homeGoals === awayGoals ? null : (homeGoals > awayGoals ? match.home : match.away);
        tournamentMatchPrivateResults.set(key, privateResult);
      } else {
        tournamentMatchPrivateResults.set(key, privateResult);
        return tournamentReply(callback, { success: true, accepted: true, waitingForOpponent: true, message: "Seu placar foi recebido. Aguardando a confirmação do outro participante." });
      }
    } else {
      return tournamentReply(callback, { success: false, error: "Este torneio aceita somente confrontos entre dois jogadores humanos." });
    }

    const phaseCompleted = completeTournamentPhaseIfReady(room);
    if (!phaseCompleted) {
      return tournamentReply(callback, { success: true, accepted: true, waitingForPhase: true,
        message: "Resultado recebido em sigilo. A fase só será publicada quando todos os confrontos forem concluídos." });
    }
    return tournamentReply(callback, { success: true, accepted: true, phaseCompleted: true,
      room: getPublicRoom(room), message: "Fase concluída e resultados publicados pelo servidor." });
  });

  // ALTERADO AQUI - V20.58: bloqueia snapshots livres enviados pelo navegador.
  // Os resultados e avanços do Torneio Online serão publicados somente pelo novo fluxo autoritativo do servidor.
  socket.on("tournament_state_update", (data = {}, callback) => {
    const room = tournamentRoomForSocket(socket, data.code);
    if (!room || room.tournament.status !== "ready") {
      return tournamentReply(callback, { success: false, error: "Torneio indisponível para atualizar o chaveamento." });
    }

    // Não aceitar placares, vencedores, campeão ou chaveamento completo fornecidos pelo cliente.
    console.warn("Atualização livre de chaveamento bloqueada:", room.code, "participante", socket.id);
    return tournamentReply(callback, {
      success: false,
      code: "TOURNAMENT_SERVER_AUTHORITY_REQUIRED",
      error: "Atualização de resultados desativada temporariamente. O servidor precisa validar cada partida antes de publicar a fase."
    });
  });

  socket.on("room_state", (data = {}) => {
    const room = rooms.get(String(data.code || "").toUpperCase());
    if (!room || room.hostId !== socket.id) return;

    room.state = data.state;
    socket.to(room.code).emit("room_state_updated", room.state);
  });

  socket.on("room_message", (data = {}) => {
    const room = rooms.get(String(data.code || "").toUpperCase());
    if (!room) return;

    const player = room.players.find(p => p.id === socket.id);
    if (!player) return;

    socket.to(room.code).emit("room_message", {
      playerId: player.playerId,
      playerName: player.name,
      event: data.event,
      payload: data.payload
    });
  });

  socket.on("leave_room", () => {
    leavePlayerRoom(socket);
  });

  socket.on("disconnect", () => {
    // ALTERADO AQUI - ligas persistentes: presença é informativa; desconectar não interrompe a liga.
    for (const room of Object.values(pfLeagueStore.leagues || {})) {
      const p = (room.participants || []).find(x => x.socketId === socket.id && !x.departed);
      if (p) { p.connected = false; p.socketId = null; room.updatedAt = Date.now(); pfLeaguePersist(); pfLeagueBroadcast(room); }
    }
    // ALTERADO AQUI - preserva a vaga/perfil de torneio para permitir reconexão do mesmo celular.
    markTournamentPlayerDisconnected(socket);
    leaveObserverRooms(socket);
    leavePlayerRoom(socket);
    console.log("Jogador desconectado:", socket.id);
  });
});

// ALTERADO AQUI - mantém o participante desconectado reservado por enquanto, para reconexão.
function markTournamentPlayerDisconnected(socket) {
  for (const room of rooms.values()) {
    if (room.mode !== "tournament") continue;
    const player = room.players.find(item => item.id === socket.id);
    if (!player) continue;
    startTournamentPresenceGrace(room, player, "O participante não retornou em até 3 minutos.");
    sendRoomUpdate(room);
    broadcastTournamentList();
    return;
  }
}

function leaveObserverRooms(socket) {
  for (const [code, room] of rooms.entries()) {
    if (!room.observers || !room.observers.has(socket.id)) continue;
    room.observers.delete(socket.id);
    socket.leave(`tournament_observers:${code}`);
  }
}

// ALTERADO AQUI - remove jogadores e observadores sem misturar os canais de gameplay.
function leavePlayerRoom(socket) {
  for (const [code, room] of rooms.entries()) {
    if (room.observers && room.observers.has(socket.id)) {
      room.observers.delete(socket.id);
      socket.leave(`tournament_observers:${code}`);
    }

    const index = room.players.findIndex(player => player.id === socket.id);
    if (index === -1) continue;
    if (room.mode === "tournament" && room.players[index].connected === false) {
      sendRoomUpdate(room);
      broadcastTournamentList();
      return;
    }

    const wasHost = room.hostId === socket.id;
    room.players.splice(index, 1);
    socket.leave(code);

    if (room.players.length === 0) {
      // Mantém a sala viva enquanto houver observadores? Não: sem participantes, encerra a sala.
      rooms.delete(code);
      io.to(`tournament_observers:${code}`).emit("tournament_room_closed", {
        code,
        reason: "O torneio foi encerrado porque não há participantes conectados."
      });
      console.log("Sala encerrada:", code);
      broadcastTournamentList();
      return;
    }

    if (wasHost) {
      room.hostId = room.players[0].id;
      room.players[0].isHost = true;
    }

    sendRoomUpdate(room);
    if (room.mode === "tournament") broadcastTournamentList();
    return;
  }
}

const PORT = process.env.PORT || 3000;

initializeNeonLeagueStorage().then(() => {
  server.listen(PORT, "0.0.0.0", () => {
    console.log(`PÊNALTI MASTER online na porta ${PORT} (Neon PostgreSQL)`);
  });
}).catch(error => {
  console.error("Falha ao inicializar o Neon:", error);
  process.exit(1);
});
