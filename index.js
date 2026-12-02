const http = require('http');
const zlib = require('zlib');
const { Pool } = require('pg');

// ==========================================
// LIGAÇÃO AO POSTGRES DO RAILWAY
// ==========================================
const connectionString =
    process.env.DATABASE_URL ||
    process.env.POSTGRES_URL ||
    process.env.DATABASE_PRIVATE_URL ||
    process.env.DATABASE_PUBLIC_URL;

const pool = connectionString
    ? new Pool({
          connectionString,
          ssl: connectionString.includes('railway.internal')
              ? false
              : { rejectUnauthorized: false }
      })
    : new Pool({
          host: process.env.PGHOST,
          port: process.env.PGPORT ? parseInt(process.env.PGPORT, 10) : 5432,
          user: process.env.PGUSER,
          password: process.env.PGPASSWORD,
          database: process.env.PGDATABASE,
          ssl: false
      });

// Configuração da Evolution API no Railway
const EVOLUTION_API_URL = (
    process.env.EVOLUTION_API_URL ||
    process.env.EVOLUTION_URL ||
    'https://evolution-api-production-02895703.up.railway.app'
).replace(/\/+$/, '');
const EVOLUTION_INSTANCE =
    process.env.EVOLUTION_INSTANCE ||
    process.env.INSTANCE_NAME ||
    'auto_bot';
const EVOLUTION_API_KEY =
    process.env.EVOLUTION_API_KEY ||
    process.env.EVOLUTION_KEY ||
    '';
const PORT = process.env.PORT || 3000;

// ID do Grupo Permitido (fallback de segurança)
const GRUPO_PERMITIDO_ID = "120363431552165371@g.us";

const sessoesAdmin = {};
const sessoesTb = {};
let ultimaDataRelatorioDiarioEnviado = '';

// Lista de todas as tabelas de fila (Índice 0 é a Mãe)
const TABELAS_FILA = [
    'fila_macrodroid',
    'fila_macrodroid_1',
    'fila_macrodroid_2',
    'fila_macrodroid_3',
    'fila_macrodroid_4',
    'fila_macrodroid_5',
    'fila_macrodroid_6',
    'fila_macrodroid_7',
    'fila_macrodroid_8',
    'fila_macrodroid_9'
];

const TABELAS_PERMITIDAS_ADDTB = [
    'tabela_precos',
    'semanais',
    'mensais',
    'diamantes',
    'comandos_customizados',
    'transecoes_pendentes',
    'fila_macrodroid',
    'memoria_aguardando',
    'pagamentos',
    'vendas_clientes'
];

let indiceUltimaFila = 0;

// Memória local para garantir sincronização imediata dos estados das filas
const memoriaFilas = {
    'fila_macrodroid': true,
    'fila_macrodroid_1': false,
    'fila_macrodroid_2': false,
    'fila_macrodroid_3': false,
    'fila_macrodroid_4': false,
    'fila_macrodroid_5': false,
    'fila_macrodroid_6': false,
    'fila_macrodroid_7': false,
    'fila_macrodroid_8': false,
    'fila_macrodroid_9': false
};

// ==========================================
// CRIAÇÃO AUTOMÁTICA DAS TABELAS E COLUNAS
// ==========================================
async function inicializarBancoDados() {
    console.log("🗄️ A verificar e criar tabelas automaticamente no Postgres do Railway...");

    await pool.query(`
        CREATE TABLE IF NOT EXISTS config_filas (
            nome_tabela TEXT PRIMARY KEY,
            ativa BOOLEAN DEFAULT FALSE
        );
    `);

    for (const tabelaFila of TABELAS_FILA) {
        await pool.query(`
            CREATE TABLE IF NOT EXISTS ${tabelaFila} (
                id SERIAL PRIMARY KEY,
                telefone TEXT,
                pacote TEXT,
                status TEXT DEFAULT 'pendente',
                sender TEXT,
                referencia TEXT,
                grupo_id TEXT,
                criado_em TIMESTAMP DEFAULT NOW()
            );
        `);
    }

    const tabelasPacotes = ['diamantes', 'mensais', 'semanais', 'tabela_precos'];
    for (const tabPacote of tabelasPacotes) {
        await pool.query(`
            CREATE TABLE IF NOT EXISTS ${tabPacote} (
                id SERIAL PRIMARY KEY,
                megas TEXT,
                valor NUMERIC
            );
        `);
    }

    await pool.query(`
        CREATE TABLE IF NOT EXISTS comandos_customizados (
            comando TEXT NOT NULL,
            grupo_id TEXT NOT NULL DEFAULT '${GRUPO_PERMITIDO_ID}',
            resposta TEXT,
            PRIMARY KEY (comando, grupo_id)
        );
    `);
    await pool.query(`ALTER TABLE comandos_customizados ADD COLUMN IF NOT EXISTS grupo_id TEXT DEFAULT '${GRUPO_PERMITIDO_ID}';`);
    await pool.query(`UPDATE comandos_customizados SET grupo_id = '${GRUPO_PERMITIDO_ID}' WHERE grupo_id IS NULL OR grupo_id = '';`);
    await pool.query(`ALTER TABLE comandos_customizados ALTER COLUMN grupo_id SET NOT NULL;`);
    try {
        await pool.query(`ALTER TABLE comandos_customizados DROP CONSTRAINT IF EXISTS comandos_customizados_pkey;`);
        await pool.query(`ALTER TABLE comandos_customizados ADD PRIMARY KEY (comando, grupo_id);`);
    } catch {
        // já possui chave primária composta
    }

    await pool.query(`
        CREATE TABLE IF NOT EXISTS transecoes_pendentes (
            id SERIAL PRIMARY KEY,
            referencia TEXT,
            valor NUMERIC,
            status TEXT DEFAULT 'pendente',
            criado_em TIMESTAMP DEFAULT NOW()
        );
    `);

    await pool.query(`
        CREATE TABLE IF NOT EXISTS memoria_aguardando (
            id SERIAL PRIMARY KEY,
            sender TEXT,
            valor NUMERIC,
            referencia TEXT,
            status TEXT DEFAULT 'pendente',
            usado_por TEXT,
            data_uso TEXT,
            telefone TEXT,
            pacote TEXT,
            grupo_id TEXT,
            enviado_em BIGINT
        );
    `);

    await pool.query(`ALTER TABLE memoria_aguardando ADD COLUMN IF NOT EXISTS telefone TEXT;`);
    await pool.query(`ALTER TABLE memoria_aguardando ADD COLUMN IF NOT EXISTS pacote TEXT;`);
    await pool.query(`ALTER TABLE memoria_aguardando ADD COLUMN IF NOT EXISTS grupo_id TEXT;`);
    await pool.query(`ALTER TABLE memoria_aguardando ADD COLUMN IF NOT EXISTS enviado_em BIGINT;`);

    await pool.query(`
        CREATE TABLE IF NOT EXISTS pagamentos (
            id SERIAL PRIMARY KEY,
            numero TEXT
        );
    `);

    await pool.query(`
        CREATE TABLE IF NOT EXISTS historico_concluidos (
            id SERIAL PRIMARY KEY,
            referencia TEXT,
            telefone TEXT,
            pacote TEXT,
            sender TEXT,
            grupo_id TEXT
        );
    `);

    await pool.query(`
        CREATE TABLE IF NOT EXISTS vendas_clientes (
            id SERIAL PRIMARY KEY,
            grupo_id TEXT,
            cliente_id TEXT,
            cliente_jid TEXT,
            telefone TEXT,
            pacote TEXT,
            megas_mb NUMERIC DEFAULT 0,
            data_dia TEXT,
            semana_chave TEXT,
            mes_chave TEXT,
            referencia TEXT,
            criado_em TIMESTAMP DEFAULT NOW()
        );
    `);

    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS grupo_id TEXT;`);
    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS cliente_id TEXT;`);
    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS cliente_jid TEXT;`);
    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS telefone TEXT;`);
    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS pacote TEXT;`);
    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS megas_mb NUMERIC DEFAULT 0;`);
    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS data_dia TEXT;`);
    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS semana_chave TEXT;`);
    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS mes_chave TEXT;`);
    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS referencia TEXT;`);
    await pool.query(`ALTER TABLE vendas_clientes ADD COLUMN IF NOT EXISTS criado_em TIMESTAMP DEFAULT NOW();`);

    await pool.query(`
        INSERT INTO config_filas (nome_tabela, ativa)
        VALUES ('fila_macrodroid', TRUE)
        ON CONFLICT (nome_tabela) DO NOTHING;
    `);

    console.log("✅ Tabelas e colunas criadas/verificadas com sucesso no Postgres!");
}

// ==========================================
// DATAS, SEMANAS, MESES, GRUPOS E MENÇÕES
// ==========================================
function obterPartesDataMaputo(dateObj = new Date()) {
    const parts = new Intl.DateTimeFormat('en-GB', {
        timeZone: 'Africa/Maputo',
        year: 'numeric',
        month: '2-digit',
        day: '2-digit',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
        weekday: 'short',
        hour12: false
    }).formatToParts(dateObj);

    const map = {};
    for (const p of parts) {
        if (p.type !== 'literal') map[p.type] = p.value;
    }

    const ano = parseInt(map.year, 10);
    const mes = parseInt(map.month, 10);
    const dia = parseInt(map.day, 10);
    const hora = parseInt(map.hour, 10);
    const minuto = parseInt(map.minute, 10);
    const segundo = parseInt(map.second, 10);

    const utcDate = new Date(Date.UTC(ano, mes - 1, dia));
    const diaSemana = utcDate.getUTCDay();
    const ultimoDiaMes = new Date(Date.UTC(ano, mes, 0)).getUTCDate();

    const dataDia = `${String(ano).padStart(4, '0')}-${String(mes).padStart(2, '0')}-${String(dia).padStart(2, '0')}`;
    const mesChave = `${String(ano).padStart(4, '0')}-${String(mes).padStart(2, '0')}`;

    const thursday = new Date(utcDate);
    thursday.setUTCDate(utcDate.getUTCDate() + (4 - (diaSemana || 7)));
    const yearStart = new Date(Date.UTC(thursday.getUTCFullYear(), 0, 1));
    const weekNo = Math.ceil((((thursday - yearStart) / 86400000) + 1) / 7);
    const semanaChave = `${thursday.getUTCFullYear()}-W${String(weekNo).padStart(2, '0')}`;

    return {
        ano,
        mes,
        dia,
        hora,
        minuto,
        segundo,
        diaSemana,
        ultimoDiaMes,
        dataDia,
        mesChave,
        semanaChave,
        isFimDeSemana: diaSemana === 0 || diaSemana === 6,
        isFimDoMes: dia === ultimoDiaMes,
        isAposDuasSemanas: dia > 14
    };
}

function extrairMegasEmMb(pacoteTexto) {
    if (!pacoteTexto || String(pacoteTexto).trim().toUpperCase() === 'N/A') return 0;
    const str = String(pacoteTexto).replace(',', '.').trim();

    const matchGb = str.match(/(\d+(?:\.\d+)?)\s*GB/i);
    if (matchGb) {
        return Math.round(parseFloat(matchGb[1]) * 1024);
    }

    const matchMb = str.match(/(\d+(?:\.\d+)?)\s*MB/i);
    if (matchMb) {
        return Math.round(parseFloat(matchMb[1]));
    }

    const matchNum = str.match(/^(\d+(?:\.\d+)?)$/);
    if (matchNum) {
        return Math.round(parseFloat(matchNum[1]));
    }

    return 0;
}

function formatarMbLegivel(totalMb) {
    const mbNum = Number(totalMb || 0);
    if (mbNum >= 1024) {
        const gb = (mbNum / 1024).toFixed(2).replace(/\.00$/, '').replace(/(\.\d)0$/, '$1');
        return `${gb}GB (${mbNum}MB)`;
    }
    return `${mbNum}MB`;
}

function montarAvisoValorForaTabela(valorPago) {
    const valorFmt = valorPago && Number(valorPago) > 0 ? `${valorPago}MT` : 'informado';
    return (
        `⚠️ *VALOR FORA DA TABELA*\n\n` +
        `• *Valor pago:* ${valorFmt}\n` +
        `• *MB:* N/A\n` +
        `• *Motivo:* O valor que efectuaste não consta na nossa tabela de preços.\n\n` +
        `📞 *Assistência:* Contacte o ADM oficial do grupo pelo *+258 85 867 4827*.`
    );
}

function resolverParticipanteReal(item, key, contextInfoMsg) {
    const candidatos = [
        key?.participantPn,
        item?.participantPn,
        key?.senderPn,
        item?.senderPn,
        contextInfoMsg?.participantPn,
        key?.participant,
        item?.participant,
        key?.remoteJid
    ].filter(Boolean);

    const jidTelefone = candidatos.find(c => String(c).includes('@s.whatsapp.net'));
    if (jidTelefone) return String(jidTelefone).trim();

    const jidLid = candidatos.find(c => String(c).includes('@lid'));
    if (jidLid) return String(jidLid).trim();

    return String(candidatos[0] || key?.remoteJid || '');
}

function montarJidMencaoValido(jidOrId) {
    if (!jidOrId) return null;
    const raw = String(jidOrId).trim();
    if (raw.endsWith('@lid')) return raw;
    if (raw.includes('@s.whatsapp.net')) {
        const num = extrairNumeroLimpo(raw);
        if (!num) return null;
        const comPais = num.length === 9 && (num.startsWith('8') || num.startsWith('2')) ? `258${num}` : num;
        return `${comPais}@s.whatsapp.net`;
    }
    const limpo = extrairNumeroLimpo(raw);
    if (!limpo) return null;
    if (limpo.length <= 15) {
        const comPais = limpo.length === 9 && (limpo.startsWith('8') || limpo.startsWith('2')) ? `258${limpo}` : limpo;
        return `${comPais}@s.whatsapp.net`;
    }
    return `${limpo}@lid`;
}

async function registarCompraCliente(clienteJid, telefone, pacote, referencia = 'N/A', grupoId = GRUPO_PERMITIDO_ID) {
    try {
        const grupoFinal = grupoId || GRUPO_PERMITIDO_ID;
        const jidMencao = montarJidMencaoValido(clienteJid) || (clienteJid ? String(clienteJid).trim() : null);
        const numeroLimpo = extrairNumeroLimpo(jidMencao || clienteJid);
        const idClienteLimpo = numeroLimpo || String(clienteJid || 'desconhecido');
        const mbComprados = extrairMegasEmMb(pacote);
        const infoData = obterPartesDataMaputo();

        await pool.query(
            `INSERT INTO vendas_clientes (grupo_id, cliente_id, cliente_jid, telefone, pacote, megas_mb, data_dia, semana_chave, mes_chave, referencia)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
            [
                grupoFinal,
                idClienteLimpo,
                jidMencao,
                telefone || null,
                pacote || 'N/A',
                mbComprados,
                infoData.dataDia,
                infoData.semanaChave,
                infoData.mesChave,
                referencia || 'N/A'
            ]
        );
    } catch (err) {
        console.log("Erro ao registar compra em vendas_clientes:", err);
    }
}

async function buscarTopCompradores(grupoId, filtroColuna, filtroValor) {
    const { rows } = await pool.query(
        `SELECT cliente_id,
                MAX(cliente_jid) AS cliente_jid,
                COALESCE(SUM(megas_mb), 0)::numeric AS total_mb
         FROM vendas_clientes
         WHERE COALESCE(grupo_id, $1) = $1
           AND ${filtroColuna} = $2
         GROUP BY cliente_id
         ORDER BY total_mb DESC, cliente_id ASC
         LIMIT 3`,
        [grupoId, filtroValor]
    );
    return rows || [];
}

function extrairMencoesTop3(rowsTop3) {
    const mencoes = [];
    for (const r of rowsTop3 || []) {
        const jid = montarJidMencaoValido(r.cliente_jid || r.cliente_id);
        if (jid && !mencoes.includes(jid)) {
            mencoes.push(jid);
        }
    }
    return mencoes;
}

async function buscarTotalMbDia(grupoId, dataDia) {
    const { rows } = await pool.query(
        `SELECT COALESCE(SUM(megas_mb), 0)::numeric AS total_mb
         FROM vendas_clientes
         WHERE COALESCE(grupo_id, $1) = $1
           AND data_dia = $2`,
        [grupoId, dataDia]
    );
    return Number(rows[0]?.total_mb || 0);
}

function formatarListaTop3(rowsTop3, vazioTexto = 'Sem compras registadas.') {
    if (!rowsTop3 || rowsTop3.length === 0) return vazioTexto;
    const medalhas = ['🥇 1º', '🥈 2º', '🥉 3º'];
    return rowsTop3
        .map((r, idx) => {
            const num = extrairNumeroLimpo(r.cliente_jid || r.cliente_id);
            const rotuloCliente = num ? `@${num}` : `ID *${r.cliente_id}*`;
            return `${medalhas[idx] || `${idx + 1}º`} ${rotuloCliente} — *${formatarMbLegivel(r.total_mb)}*`;
        })
        .join('\n');
}

async function enviarRelatorioDiario2359(dataDia) {
    const { rows: gruposRows } = await pool.query(
        `SELECT DISTINCT COALESCE(grupo_id, $1) AS grupo_id
         FROM vendas_clientes
         WHERE data_dia = $2`,
        [GRUPO_PERMITIDO_ID, dataDia]
    );

    const gruposAlvo = gruposRows.length > 0
        ? gruposRows.map(g => g.grupo_id).filter(Boolean)
        : [GRUPO_PERMITIDO_ID];

    for (const grupoId of gruposAlvo) {
        const totalMbDia = await buscarTotalMbDia(grupoId, dataDia);
        const top3Dia = await buscarTopCompradores(grupoId, 'data_dia', dataDia);
        const mencoes = extrairMencoesTop3(top3Dia);

        const textoRelatorio =
            `📊 *RELATÓRIO DE COMPRAS DO DIA (${dataDia})*\n` +
            `🕒 *Fecho das 23:59:59*\n\n` +
            `📦 *Total Comprado no Dia:* *${formatarMbLegivel(totalMbDia)}*\n\n` +
            `🏆 *MELHORES 3 COMPRADORES DO DIA:*\n` +
            `${formatarListaTop3(top3Dia, 'Nenhuma compra registada hoje.')}`;

        await enviarMensagemTexto(grupoId, textoRelatorio, { mentions: mencoes });
    }
}

function iniciarMonitorRelatorioDiario() {
    setInterval(async () => {
        try {
            const agora = obterPartesDataMaputo();
            if (agora.hora === 23 && agora.minuto === 59 && agora.segundo === 59) {
                if (ultimaDataRelatorioDiarioEnviado !== agora.dataDia) {
                    ultimaDataRelatorioDiarioEnviado = agora.dataDia;
                    await enviarRelatorioDiario2359(agora.dataDia);
                }
            }
        } catch (err) {
            console.log("Erro no monitor do relatório diário 23:59:59:", err);
        }
    }, 1000);
}

// ==========================================
// CAMADA DE COMUNICAÇÃO COM EVOLUTION API
// ==========================================
async function evoRequest(endpoint, method = 'POST', body = null) {
    const url = `${EVOLUTION_API_URL}${endpoint}`;
    const headers = {
        'Content-Type': 'application/json'
    };
    if (EVOLUTION_API_KEY) {
        headers['apikey'] = EVOLUTION_API_KEY;
    }

    const options = { method, headers };
    if (body && method !== 'GET') {
        options.body = JSON.stringify(body);
    }

    const res = await fetch(url, options);
    const textRes = await res.text();
    let parsed = null;
    try {
        parsed = textRes ? JSON.parse(textRes) : null;
    } catch {
        parsed = textRes;
    }

    if (!res.ok) {
        throw new Error(`Evolution API [${res.status}] em ${endpoint}: ${typeof parsed === 'string' ? parsed : JSON.stringify(parsed)}`);
    }
    return parsed;
}

function formatarNumeroParaEvo(jidOrPhone) {
    if (!jidOrPhone) return '';
    return String(jidOrPhone).trim();
}

function extrairNumeroLimpo(jidOrPhone) {
    if (!jidOrPhone) return '';
    return String(jidOrPhone).split('@')[0].split(':')[0].replace(/\D/g, '');
}

function normalizarJidParticipante(jidOrPhone) {
    if (!jidOrPhone) return '';
    const str = String(jidOrPhone).trim();
    if (str.endsWith('@lid')) return str;
    const limpo = extrairNumeroLimpo(str);
    if (!limpo) return '';
    const comPais = limpo.length === 9 && (limpo.startsWith('8') || limpo.startsWith('2')) ? `258${limpo}` : limpo;
    return `${comPais}@s.whatsapp.net`;
}

function obterContextInfoMensagem(msgObj, item = null) {
    return (
        msgObj?.extendedTextMessage?.contextInfo ||
        msgObj?.contextInfo ||
        msgObj?.imageMessage?.contextInfo ||
        msgObj?.videoMessage?.contextInfo ||
        msgObj?.documentMessage?.contextInfo ||
        item?.contextInfo ||
        {}
    );
}

function extrairReferenciaComprovativo(texto) {
    if (!texto) return 'N/A';
    const match = texto.match(/(?:Confirmado|ID da transacao)[:\s]+([A-Za-z0-9._-]+)/i);
    if (!match || !match[1]) return 'N/A';
    return match[1].replace(/\.+$/, '').trim();
}

function extrairValorComprovativo(texto) {
    if (!texto) return 0;
    const match = texto.match(/(?:Transferiste|enviaste|valor[:\s]*)?\s*(\d+(?:\.\d{1,2})?)\s*MT/i);
    if (!match || !match[1]) return 0;
    return parseFloat(match[1]);
}

function extrairTelefoneComprovativo(texto) {
    if (!texto) return null;
    const textoSemPara = texto.replace(/para\s+(?:conta\s+)?(258)?(8[457]\d{7})/gi, 'REMOVIDO');
    const numerosEncontrados = textoSemPara.match(/\b(8[45]\s*\d{3}\s*\d{4}|8[45]\d{7})\b/g) || [];
    if (numerosEncontrados.length === 0) return null;
    const ultimoNum = numerosEncontrados[numerosEncontrados.length - 1].replace(/\D/g, '');
    if (ultimoNum.length === 9 && (ultimoNum.startsWith('84') || ultimoNum.startsWith('85'))) {
        return ultimoNum;
    }
    return null;
}

function formatarTempoDecorrido(timestampMs) {
    if (!timestampMs || Number.isNaN(Number(timestampMs))) return 'há pouco tempo';
    const diffSeg = Math.max(0, Math.floor((Date.now() - Number(timestampMs)) / 1000));
    if (diffSeg < 60) return `há ${diffSeg} seg`;
    const diffMin = Math.floor(diffSeg / 60);
    if (diffMin < 60) return `há ${diffMin} min`;
    const horas = Math.floor(diffMin / 60);
    const minutos = diffMin % 60;
    if (horas < 24) {
        return minutos > 0 ? `há ${horas}h ${minutos}min` : `há ${horas}h`;
    }
    const dias = Math.floor(horas / 24);
    return `há ${dias}d ${horas % 24}h`;
}

async function enviarMensagemTexto(jid, texto, opcoes = {}) {
    const payload = {
        number: formatarNumeroParaEvo(jid),
        text: texto
    };

    if (opcoes.mentions && opcoes.mentions.length > 0) {
        const mencoesFormatadas = opcoes.mentions
            .map(m => montarJidMencaoValido(m) || formatarNumeroParaEvo(m))
            .filter(Boolean);
        payload.mentioned = mencoesFormatadas;
        payload.mentionedJid = mencoesFormatadas;
    }

    if (opcoes.quotedKey) {
        payload.quoted = {
            key: opcoes.quotedKey
        };
    }

    return await evoRequest(`/message/sendText/${EVOLUTION_INSTANCE}`, 'POST', payload);
}

async function enviarImagemSemLegenda(jid, base64Png, opcoes = {}) {
    const payload = {
        number: formatarNumeroParaEvo(jid),
        mediatype: 'image',
        mimetype: 'image/png',
        fileName: 'fila.png',
        media: base64Png
    };

    if (opcoes.quotedKey) {
        payload.quoted = {
            key: opcoes.quotedKey
        };
    }

    return await evoRequest(`/message/sendMedia/${EVOLUTION_INSTANCE}`, 'POST', payload);
}

async function obterLinkConviteGrupo(groupJid) {
    const data = await evoRequest(
        `/group/inviteCode/${EVOLUTION_INSTANCE}?groupJid=${encodeURIComponent(groupJid)}`,
        'GET'
    );

    const urlDireta =
        data?.inviteUrl ||
        data?.url ||
        data?.data?.inviteUrl ||
        data?.data?.url;

    if (urlDireta) return urlDireta;

    const codigo =
        data?.code ||
        data?.inviteCode ||
        data?.data?.code ||
        data?.data?.inviteCode;

    if (codigo) {
        return String(codigo).startsWith('http')
            ? String(codigo)
            : `https://chat.whatsapp.com/${codigo}`;
    }

    return null;
}

// ==========================================
// GERADOR DE IMAGEM PNG NITIDA DO PAINEL DE FILA
// ==========================================
const FONT_7X9 = {
    '0': ['0111110', '1100011', '1100111', '1101011', '1110011', '1100011', '1100011', '1100011', '0111110'],
    '1': ['0001100', '0011100', '0111100', '0001100', '0001100', '0001100', '0001100', '0001100', '0111111'],
    '2': ['0111110', '1100011', '0000011', '0000110', '0001100', '0011000', '0110000', '1100000', '1111111'],
    '3': ['1111110', '0000110', '0001100', '0011110', '0000011', '0000011', '0000011', '1100011', '0111110'],
    '4': ['0000110', '0001110', '0011110', '0110110', '1100110', '1111111', '0000110', '0000110', '0000110'],
    '5': ['1111111', '1100000', '1100000', '1111110', '0000011', '0000011', '0000011', '1100011', '0111110'],
    '6': ['0011110', '0110000', '1100000', '1111110', '1100011', '1100011', '1100011', '1100011', '0111110'],
    '7': ['1111111', '1100011', '0000110', '0001100', '0001100', '0011000', '0011000', '0011000', '0011000'],
    '8': ['0111110', '1100011', '1100011', '0111110', '1100011', '1100011', '1100011', '1100011', '0111110'],
    '9': ['0111110', '1100011', '1100011', '1100011', '0111111', '0000011', '0000011', '0000110', '0111100'],
    'A': ['0011100', '0110110', '1100011', '1100011', '1111111', '1100011', '1100011', '1100011', '1100011'],
    'B': ['1111110', '1100011', '1100011', '1111110', '1100011', '1100011', '1100011', '1100011', '1111110'],
    'C': ['0111110', '1100011', '1100000', '1100000', '1100000', '1100000', '1100000', '1100011', '0111110'],
    'D': ['1111100', '1100110', '1100011', '1100011', '1100011', '1100011', '1100011', '1100110', '1111100'],
    'E': ['1111111', '1100000', '1100000', '1111110', '1100000', '1100000', '1100000', '1100000', '1111111'],
    'F': ['1111111', '1100000', '1100000', '1111110', '1100000', '1100000', '1100000', '1100000', '1100000'],
    'G': ['0111110', '1100011', '1100000', '1100000', '1100111', '1100011', '1100011', '1100011', '0111111'],
    'H': ['1100011', '1100011', '1100011', '1111111', '1100011', '1100011', '1100011', '1100011', '1100011'],
    'I': ['0111110', '0001100', '0001100', '0001100', '0001100', '0001100', '0001100', '0001100', '0111110'],
    'J': ['0011111', '0000110', '0000110', '0000110', '0000110', '1100110', '1100110', '1100110', '0111100'],
    'K': ['1100011', '1100110', '1101100', '1111000', '1110000', '1111000', '1101100', '1100110', '1100011'],
    'L': ['1100000', '1100000', '1100000', '1100000', '1100000', '1100000', '1100000', '1100000', '1111111'],
    'M': ['1100011', '1110111', '1111111', '1101011', '1100011', '1100011', '1100011', '1100011', '1100011'],
    'N': ['1100011', '1110011', '1111011', '1101111', '1101111', '1100111', '1100011', '1100011', '1100011'],
    'O': ['0111110', '1100011', '1100011', '1100011', '1100011', '1100011', '1100011', '1100011', '0111110'],
    'P': ['1111110', '1100011', '1100011', '1111110', '1100000', '1100000', '1100000', '1100000', '1100000'],
    'Q': ['0111110', '1100011', '1100011', '1100011', '1100011', '1101011', '1100110', '0111101', '0000011'],
    'R': ['1111110', '1100011', '1100011', '1111110', '1101100', '1100110', '1100011', '1100011', '1100011'],
    'S': ['0111110', '1100011', '1100000', '0111100', '0000110', '0000011', '0000011', '1100011', '0111110'],
    'T': ['1111111', '0001100', '0001100', '0001100', '0001100', '0001100', '0001100', '0001100', '0001100'],
    'U': ['1100011', '1100011', '1100011', '1100011', '1100011', '1100011', '1100011', '1100011', '0111110'],
    'V': ['1100011', '1100011', '1100011', '1100011', '1100011', '1100011', '0110110', '0011100', '0001000'],
    'W': ['1100011', '1100011', '1100011', '1100011', '1101011', '1111111', '1110111', '1100011', '1100011'],
    'X': ['1100011', '1100011', '0110110', '0011100', '0011100', '0110110', '1100011', '1100011', '1100011'],
    'Y': ['1100011', '1100011', '0110110', '0011100', '0001100', '0001100', '0001100', '0001100', '0001100'],
    'Z': ['1111111', '0000011', '0000110', '0001100', '0011000', '0110000', '1100000', '1100011', '1111111'],
    ':': ['0000000', '0001100', '0001100', '0000000', '0000000', '0001100', '0001100', '0000000', '0000000'],
    '/': ['0000011', '0000110', '0001100', '0011000', '0011000', '0110000', '1100000', '0000000', '0000000'],
    '-': ['0000000', '0000000', '0000000', '0000000', '1111111', '0000000', '0000000', '0000000', '0000000'],
    '.': ['0000000', '0000000', '0000000', '0000000', '0000000', '0000000', '0011100', '0011100', '0000000'],
    ',': ['0000000', '0000000', '0000000', '0000000', '0000000', '0000000', '0001100', '0001100', '0011000'],
    '*': ['0000000', '0010100', '1010101', '0111110', '1111111', '0111110', '1010101', '0010100', '0000000'],
    '(': ['0000110', '0001100', '0011000', '0011000', '0011000', '0011000', '0011000', '0001100', '0000110'],
    ')': ['0110000', '0011000', '0001100', '0001100', '0001100', '0001100', '0001100', '0011000', '0110000'],
    '[': ['0011111', '0011000', '0011000', '0011000', '0011000', '0011000', '0011000', '0011000', '0011111'],
    ']': ['1111100', '0001100', '0001100', '0001100', '0001100', '0001100', '0001100', '0001100', '1111100'],
    ' ': ['0000000', '0000000', '0000000', '0000000', '0000000', '0000000', '0000000', '0000000', '0000000']
};

function normalizarAsciiPainel(str) {
    return String(str || '')
        .normalize('NFD')
        .replace(/[\u0300-\u036f]/g, '')
        .toUpperCase();
}

function criarCanvasPixel(width, height, bgColor = [10, 14, 12]) {
    const buf = Buffer.alloc(width * height * 4);
    for (let i = 0; i < width * height; i++) {
        buf[i * 4] = bgColor[0];
        buf[i * 4 + 1] = bgColor[1];
        buf[i * 4 + 2] = bgColor[2];
        buf[i * 4 + 3] = 255;
    }

    function blendPixel(px, py, color, alpha) {
        if (px < 0 || py < 0 || px >= width || py >= height || alpha <= 0) return;
        const a = Math.min(1, alpha);
        const idx = (py * width + px) * 4;
        buf[idx] = Math.round(buf[idx] * (1 - a) + color[0] * a);
        buf[idx + 1] = Math.round(buf[idx + 1] * (1 - a) + color[1] * a);
        buf[idx + 2] = Math.round(buf[idx + 2] * (1 - a) + color[2] * a);
        buf[idx + 3] = 255;
    }

    function fillRect(x, y, w, h, color) {
        const x0 = Math.max(0, Math.floor(x));
        const y0 = Math.max(0, Math.floor(y));
        const x1 = Math.min(width, Math.floor(x + w));
        const y1 = Math.min(height, Math.floor(y + h));
        for (let py = y0; py < y1; py++) {
            for (let px = x0; px < x1; px++) {
                const idx = (py * width + px) * 4;
                buf[idx] = color[0];
                buf[idx + 1] = color[1];
                buf[idx + 2] = color[2];
                buf[idx + 3] = 255;
            }
        }
    }

    function strokeRect(x, y, w, h, thickness, color) {
        fillRect(x, y, w, thickness, color);
        fillRect(x, y + h - thickness, w, thickness, color);
        fillRect(x, y, thickness, h, color);
        fillRect(x + w - thickness, y, thickness, h, color);
    }

    function drawText(text, x, y, scale, color) {
        const clean = normalizarAsciiPainel(text);
        let cursorX = x;
        for (let i = 0; i < clean.length; i++) {
            const ch = clean[i];
            const glyph = FONT_7X9[ch] || FONT_7X9[' '];
            for (let r = 0; r < 9; r++) {
                const rowBits = glyph[r];
                for (let c = 0; c < 7; c++) {
                    if (rowBits[c] === '1') {
                        const bx = Math.round(cursorX + c * scale);
                        const by = Math.round(y + r * scale);
                        const sw = Math.max(1, Math.round(scale));
                        const sh = Math.max(1, Math.round(scale));
                        fillRect(bx, by, sw, sh, color);

                        if (scale >= 3) {
                            const prevCol = c > 0 && rowBits[c - 1] === '1';
                            const nextCol = c < 6 && rowBits[c + 1] === '1';
                            const topRow = r > 0 && glyph[r - 1][c] === '1';
                            const botRow = r < 8 && glyph[r + 1][c] === '1';
                            if (!prevCol && !topRow) blendPixel(bx - 1, by - 1, color, 0.28);
                            if (!nextCol && !topRow) blendPixel(bx + sw, by - 1, color, 0.28);
                            if (!prevCol && !botRow) blendPixel(bx - 1, by + sh, color, 0.28);
                            if (!nextCol && !botRow) blendPixel(bx + sw, by + sh, color, 0.28);
                        }
                    }
                }
            }
            cursorX += 8 * scale;
        }
    }

    function drawCenteredText(text, centerX, y, scale, color) {
        const clean = normalizarAsciiPainel(text);
        const totalW = clean.length * 8 * scale - scale;
        drawText(clean, Math.floor(centerX - totalW / 2), y, scale, color);
    }

    return { width, height, buf, fillRect, strokeRect, drawText, drawCenteredText };
}

function crc32Buffer(buf) {
    let crc = 0xffffffff;
    for (let i = 0; i < buf.length; i++) {
        crc ^= buf[i];
        for (let k = 0; k < 8; k++) {
            crc = (crc & 1) ? (0xedb88320 ^ (crc >>> 1)) : (crc >>> 1);
        }
    }
    return (crc ^ 0xffffffff) >>> 0;
}

function criarChunkPng(tipo, dados) {
    const len = Buffer.alloc(4);
    len.writeUInt32BE(dados.length, 0);
    const tipoBuf = Buffer.from(tipo, 'ascii');
    const crcInput = Buffer.concat([tipoBuf, dados]);
    const crc = Buffer.alloc(4);
    crc.writeUInt32BE(crc32Buffer(crcInput), 0);
    return Buffer.concat([len, tipoBuf, dados, crc]);
}

function codificarPng(canvas) {
    const { width, height, buf } = canvas;
    const raw = Buffer.alloc((width * 4 + 1) * height);

    for (let y = 0; y < height; y++) {
        const rowStart = y * (width * 4 + 1);
        raw[rowStart] = 0;
        buf.copy(raw, rowStart + 1, y * width * 4, (y + 1) * width * 4);
    }

    const compressed = zlib.deflateSync(raw, { level: 6 });

    const ihdr = Buffer.alloc(13);
    ihdr.writeUInt32BE(width, 0);
    ihdr.writeUInt32BE(height, 4);
    ihdr[8] = 8;
    ihdr[9] = 6;
    ihdr[10] = 0;
    ihdr[11] = 0;
    ihdr[12] = 0;

    const signature = Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]);
    return Buffer.concat([
        signature,
        criarChunkPng('IHDR', ihdr),
        criarChunkPng('IDAT', compressed),
        criarChunkPng('IEND', Buffer.alloc(0))
    ]);
}

function gerarImagemPainelFilaBase64(dadosPainel) {
    const width = 1200;
    const maxLinhasVisiveis = Math.min(dadosPainel.itens.length, 10);
    const alturaLista = maxLinhasVisiveis > 0 ? maxLinhasVisiveis * 96 + 24 : 104;
    const height = 470 + alturaLista;

    const c = criarCanvasPixel(width, height, [10, 14, 12]);

    c.fillRect(0, 0, width, 240, [14, 42, 24]);
    c.fillRect(0, 150, width, 90, [10, 14, 12]);

    c.drawText('DJUMASTT', 52, 34, 6, [52, 211, 153]);
    c.drawText('TECHNOLOGIES', 440, 34, 6, [245, 245, 245]);

    c.drawText('EMPRESA DJUMASTT . FILA DE ENVIOS AO VIVO', 52, 102, 2, [209, 213, 219]);
    c.drawText(`${dadosPainel.dataHora} . CABO DELGADO`, 52, 134, 2, [156, 163, 175]);
    c.drawText(`GRUPO: ${dadosPainel.nomeGrupo}`, 52, 166, 3, [243, 244, 246]);

    const cardW = 346;
    const cardH = 152;
    const gap = 30;
    const startX = 52;
    const cardY = 215;

    c.fillRect(startX, cardY, cardW, cardH, [18, 20, 19]);
    c.strokeRect(startX, cardY, cardW, cardH, 3, [55, 65, 60]);
    c.drawCenteredText(String(dadosPainel.totalNaFila), startX + cardW / 2, cardY + 24, 7, [255, 255, 255]);
    c.drawCenteredText('NA FILA', startX + cardW / 2, cardY + 104, 3, [156, 163, 175]);

    const c2X = startX + cardW + gap;
    c.fillRect(c2X, cardY, cardW, cardH, [14, 34, 22]);
    c.strokeRect(c2X, cardY, cardW, cardH, 3, [34, 197, 94]);
    c.drawCenteredText(String(dadosPainel.totalAEnviar), c2X + cardW / 2, cardY + 24, 7, [34, 197, 94]);
    c.drawCenteredText('A ENVIAR', c2X + cardW / 2, cardY + 104, 3, [134, 239, 172]);

    const c3X = c2X + cardW + gap;
    c.fillRect(c3X, cardY, cardW, cardH, [36, 25, 10]);
    c.strokeRect(c3X, cardY, cardW, cardH, 3, [245, 158, 11]);
    c.drawCenteredText(String(dadosPainel.totalAguardando), c3X + cardW / 2, cardY + 24, 7, [245, 158, 11]);
    c.drawCenteredText('A AGUARDAR', c3X + cardW / 2, cardY + 104, 3, [252, 211, 77]);

    const listaY = cardY + cardH + 32;
    if (maxLinhasVisiveis === 0) {
        c.fillRect(52, listaY, width - 104, 76, [20, 22, 21]);
        c.drawText('NENHUM PEDIDO PENDENTE NO MOMENTO.', 82, listaY + 26, 3, [209, 213, 219]);
    } else {
        for (let i = 0; i < maxLinhasVisiveis; i++) {
            const item = dadosPainel.itens[i];
            const rowY = listaY + i * 94;
            c.fillRect(52, rowY, width - 104, 78, [20, 22, 21]);
            c.fillRect(52, rowY, 8, 78, [245, 158, 11]);

            c.drawText(String(i + 1), 80, rowY + 24, 4, [209, 213, 219]);
            c.drawText(item.telefoneMascarado, 150, rowY + 12, 4, [255, 255, 255]);
            c.drawText(`MEGAS . ESPERA ${item.tempoEspera}`, 150, rowY + 48, 2, [156, 163, 175]);
            c.drawText(String(item.pacote), 820, rowY + 14, 4, [251, 191, 36]);
            c.drawText('NA FILA', 930, rowY + 48, 2, [156, 163, 175]);
        }
    }

    const rodapeY = height - 52;
    c.fillRect(52, rodapeY - 16, width - 104, 2, [38, 42, 40]);
    c.drawText('PROCESSAMENTO AUTOMATICO 24/7', 52, rodapeY, 2, [229, 231, 235]);
    c.drawText('MEGAS RAPIDOS . SEM FILAS DE ESPERA', 620, rodapeY, 2, [248, 113, 113]);

    const pngBuffer = codificarPng(c);
    return pngBuffer.toString('base64');
}

async function apagarMensagem(messageKey) {
    return await evoRequest(`/chat/deleteMessageForEveryone/${EVOLUTION_INSTANCE}`, 'DELETE', {
        id: messageKey.id,
        fromMe: !!messageKey.fromMe,
        remoteJid: messageKey.remoteJid,
        participant: messageKey.participant
    });
}

async function removerParticipanteGrupo(groupJid, participantJid) {
    const candidatos = [...new Set([
        formatarNumeroParaEvo(participantJid),
        normalizarJidParticipante(participantJid),
        extrairNumeroLimpo(participantJid) ? `${extrairNumeroLimpo(participantJid)}@s.whatsapp.net` : ''
    ].filter(Boolean))];

    let ultimoErro = null;
    for (const alvo of candidatos) {
        try {
            return await evoRequest(`/group/updateParticipant/${EVOLUTION_INSTANCE}?groupJid=${encodeURIComponent(groupJid)}`, 'POST', {
                action: 'remove',
                participants: [alvo]
            });
        } catch (err) {
            ultimoErro = err;
        }
    }
    throw ultimoErro || new Error('Falha ao remover participante do grupo.');
}

async function alterarConfigGrupo(groupJid, setting) {
    return await evoRequest(`/group/updateSetting/${EVOLUTION_INSTANCE}?groupJid=${encodeURIComponent(groupJid)}`, 'POST', {
        action: setting
    });
}

async function obterMetadadosGrupo(groupJid) {
    return await evoRequest(`/group/findGroupInfos/${EVOLUTION_INSTANCE}?groupJid=${encodeURIComponent(groupJid)}`, 'GET');
}

// ==========================================
// FILAS E DISPOSITIVOS (POSTGRES)
// ==========================================
async function carregarConfigFilas() {
    try {
        const { rows } = await pool.query('SELECT nome_tabela, ativa FROM config_filas');
        if (rows && rows.length > 0) {
            rows.forEach(item => {
                if (item.nome_tabela in memoriaFilas) {
                    memoriaFilas[item.nome_tabela] = !!item.ativa;
                }
            });
        }
    } catch (e) {
        console.log("Erro ao carregar estados iniciais das filas:", e);
    }
}

async function obterProximaTabelaFila() {
    let indicesAtivos = [];
    TABELAS_FILA.forEach((tabela, idx) => {
        if (memoriaFilas[tabela] === true) {
            indicesAtivos.push(idx);
        }
    });

    if (indicesAtivos.length === 0) {
        return 'fila_macrodroid';
    }

    let proximoIndiceValido = indicesAtivos.find(idx => idx > indiceUltimaFila);

    if (proximoIndiceValido === undefined) {
        proximoIndiceValido = indicesAtivos[0];
    }

    indiceUltimaFila = proximoIndiceValido;
    return TABELAS_FILA[proximoIndiceValido];
}

async function inserirNaFilaAtiva(dadosPedido) {
    const tabelaDestino = await obterProximaTabelaFila();
    try {
        await pool.query(
            `INSERT INTO ${tabelaDestino} (telefone, pacote, status, sender, referencia, grupo_id)
             VALUES ($1, $2, $3, $4, $5, $6)`,
            [
                dadosPedido.telefone,
                dadosPedido.pacote,
                dadosPedido.status || 'pendente',
                dadosPedido.sender,
                dadosPedido.referencia,
                dadosPedido.grupo_id
            ]
        );
        await registarCompraCliente(
            dadosPedido.sender,
            dadosPedido.telefone,
            dadosPedido.pacote,
            dadosPedido.referencia,
            dadosPedido.grupo_id
        );
        console.log(`Pedido direcionado com sucesso para a tabela: ${tabelaDestino}`);
    } catch (error) {
        console.log(`Erro ao inserir na tabela ${tabelaDestino}:`, error);
    }
    return tabelaDestino;
}

async function listarItensPendentesFilaOrdenados() {
    const filasParaConsultar = ['fila_macrodroid'];
    for (const tabFila of TABELAS_FILA.slice(1)) {
        if (memoriaFilas[tabFila] === true) {
            filasParaConsultar.push(tabFila);
        }
    }

    const listaPendentes = [];
    for (const tabelaAtual of filasParaConsultar) {
        try {
            const { rows } = await pool.query(
                `SELECT id, telefone, pacote, status, referencia, criado_em
                 FROM ${tabelaAtual}
                 WHERE status = 'pendente'
                 ORDER BY id ASC`
            );
            for (const r of rows) {
                listaPendentes.push({
                    tabela: tabelaAtual,
                    id: r.id,
                    telefone: r.telefone,
                    pacote: r.pacote,
                    referencia: r.referencia,
                    criado_em: r.criado_em
                });
            }
        } catch {
            // ignora tabela caso não exista
        }
    }

    return listaPendentes;
}

function formatarNomeDispositivo(nomeTabela) {
    if (!nomeTabela) return "Dispositivo 1";
    if (nomeTabela === 'fila_macrodroid') return "Dispositivo 1";
    if (nomeTabela.startsWith('fila_macrodroid_')) {
        const num = nomeTabela.split('_').pop();
        return `Dispositivo ${parseInt(num, 10) + 1}`;
    }
    return "Dispositivo 1";
}

// ==========================================
// FUNÇÃO CENTRALIZADA DE PROCESSAMENTO DE PACOTE
// ==========================================
async function buscarPacoteNaTabela(nomeTabela, valorPagamento, pacoteInput) {
    if (valorPagamento) {
        const resVal = await pool.query(
            `SELECT * FROM ${nomeTabela} WHERE valor = $1 LIMIT 1`,
            [valorPagamento]
        );
        if (resVal.rows.length > 0) return resVal.rows[0];
    }
    if (pacoteInput) {
        const resPac = await pool.query(
            `SELECT * FROM ${nomeTabela} WHERE megas ILIKE $1 LIMIT 1`,
            [`%${pacoteInput}%`]
        );
        if (resPac.rows.length > 0) return resPac.rows[0];
    }
    return null;
}

async function identificarEProcessarPacote(valorPagamento, pacoteInput) {
    let dadosEncontrados = null;
    let tipoOferta = 'normal';
    let encontradoNaTabela = false;

    dadosEncontrados = await buscarPacoteNaTabela('diamantes', valorPagamento, pacoteInput);
    if (dadosEncontrados) {
        tipoOferta = 'diamante';
        encontradoNaTabela = true;
    }

    if (!dadosEncontrados) {
        dadosEncontrados = await buscarPacoteNaTabela('mensais', valorPagamento, pacoteInput);
        if (dadosEncontrados) {
            tipoOferta = 'mensal';
            encontradoNaTabela = true;
        }
    }

    if (!dadosEncontrados) {
        dadosEncontrados = await buscarPacoteNaTabela('semanais', valorPagamento, pacoteInput);
        if (dadosEncontrados) {
            tipoOferta = 'semanal';
            encontradoNaTabela = true;
        }
    }

    if (!dadosEncontrados) {
        dadosEncontrados = await buscarPacoteNaTabela('tabela_precos', valorPagamento, pacoteInput);
        if (dadosEncontrados) {
            tipoOferta = 'normal';
            encontradoNaTabela = true;
        }
    }

    const nomePacoteFinal = dadosEncontrados?.megas || pacoteInput || 'N/A';
    const valorFinal = dadosEncontrados?.valor || valorPagamento || 0;

    if (!tipoOferta || tipoOferta === 'normal') {
        const pLower = String(nomePacoteFinal).toLowerCase();
        if (pLower.includes('diamante')) tipoOferta = 'diamante';
        else if (pLower.includes('mensal') || pLower.includes('30 dias')) tipoOferta = 'mensal';
        else if (pLower.includes('semanal') || pLower.includes('7 dias')) tipoOferta = 'semanal';
    }

    return {
        megas: nomePacoteFinal,
        valor: valorFinal,
        tipo: tipoOferta,
        encontradoNaTabela
    };
}

// ==========================================
// BOAS-VINDAS E EVENTOS DE GRUPO
// ==========================================
const membrosCumprimentados = new Set();

async function enviarBoasVindas(grupoId, membroInput) {
    let jidFinal = "";

    if (typeof membroInput === 'object' && membroInput !== null) {
        jidFinal = membroInput.phoneNumber || membroInput.id || membroInput.jid || "";
    } else if (typeof membroInput === 'string') {
        jidFinal = membroInput;
    }

    if (!jidFinal) return;

    if (!jidFinal.includes('@')) {
        jidFinal = `${jidFinal}@s.whatsapp.net`;
    }

    if (membrosCumprimentados.has(jidFinal)) return;
    membrosCumprimentados.add(jidFinal);

    setTimeout(() => membrosCumprimentados.delete(jidFinal), 60000);

    const numeroApenas = extrairNumeroLimpo(jidFinal);
    const usuarioTag = `@${numeroApenas}`;

    const msgBoasVindas =
        `👋 *𝙱𝙴𝙼-𝚅𝙸𝙽𝙳𝙾(𝙰)* 👋\n\n` +
        `*🎉 Bem-vindo(a) ${usuarioTag},\n` +
        `Você entrou no grupo -{⚡Vendas de Megas⚡}\n` +
        `*📦 Para ver os pacotes* disponíveis: \n` +
        `\`👉 Tabela\` ou  \`Preços\`\n\n` +
        `*👉 Para Diamante:* \`ilimitado\`\n\n` +
        `🏧 *Para ver as formas de pagamento:*\n` +
        `👉 \`Pagamento\`\n\n` +
        `*💬 Dúvidas? Fale com o ADM do grupo.*\n\n` +
        `_☎️+258 85 867 4827\n\n` +
        `*⚡ Ofertas rápidas, seguras e sem complicações*`;

    await enviarMensagemTexto(grupoId, msgBoasVindas, { mentions: [jidFinal] });
}

async function processarAtualizacaoGrupo(data) {
    try {
        const groupId = data?.id || data?.jid || data?.remoteJid;
        const action = data?.action;
        const participants = data?.participants || [];

        if (groupId === GRUPO_PERMITIDO_ID && action === 'add') {
            for (const novoMembro of participants) {
                await enviarBoasVindas(groupId, novoMembro);
            }
        }
    } catch (err) {
        console.log("Erro ao processar atualização de grupo:", err);
    }
}

// ==========================================
// PROCESSAMENTO DE MENSAGENS (WEBHOOK)
// ==========================================
function extrairTextoMensagem(msgObj) {
    if (!msgObj) return "";
    return (
        msgObj.conversation ||
        msgObj.extendedTextMessage?.text ||
        msgObj.imageMessage?.caption ||
        msgObj.documentMessage?.caption ||
        msgObj.videoMessage?.caption ||
        ""
    ).trim();
}

async function verificarAdmin(groupJid, userJid) {
    try {
        const metadata = await obterMetadadosGrupo(groupJid);
        const lista = metadata?.participants || metadata?.data?.participants || [];
        const alvoNumero = extrairNumeroLimpo(userJid);

        const encontrado = lista.find(p => {
            const pId = p.id || p.jid || p.phoneNumber || "";
            return pId === userJid || (alvoNumero && extrairNumeroLimpo(pId) === alvoNumero);
        });

        if (!encontrado) return false;
        return encontrado.admin === 'admin' || encontrado.admin === 'superadmin' || encontrado.isAdmin === true || encontrado.isSuperAdmin === true;
    } catch (err) {
        console.log("Erro ao verificar admin:", err);
        return false;
    }
}

// Insere registo dinâmico via .addtb criando a coluna automaticamente se ainda não existir
async function inserirDinamicoAddTb(tabela, dadosObj) {
    if (!TABELAS_PERMITIDAS_ADDTB.includes(tabela)) {
        throw new Error('Tabela não permitida.');
    }

    const colunas = Object.keys(dadosObj);
    const valores = Object.values(dadosObj);

    for (const col of colunas) {
        if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(col)) {
            throw new Error(`Nome de coluna inválido: ${col}`);
        }
        await pool.query(`ALTER TABLE ${tabela} ADD COLUMN IF NOT EXISTS ${col} TEXT;`);
    }

    const placeholders = colunas.map((_, idx) => `$${idx + 1}`).join(', ');
    const sql = `INSERT INTO ${tabela} (${colunas.join(', ')}) VALUES (${placeholders})`;
    await pool.query(sql, valores);
}

async function buscarRegistoComprovativoUsado(referencia) {
    if (!referencia || referencia === 'N/A') return null;

    const resMem = await pool.query(
        `SELECT * FROM memoria_aguardando
         WHERE UPPER(TRIM(referencia)) = UPPER(TRIM($1))
         AND status = 'usado'
         ORDER BY id DESC LIMIT 1`,
        [String(referencia).trim()]
    );

    if (resMem.rows[0]) {
        const row = resMem.rows[0];
        return {
            sender: row.sender || null,
            usado_por: row.usado_por || (row.sender ? `@${extrairNumeroLimpo(row.sender)}` : '@Cliente'),
            data_uso: row.data_uso || 'N/A'
        };
    }

    return null;
}

async function buscarRegistoAguardandoConfirmacao(referencia) {
    if (!referencia || referencia === 'N/A') return null;

    const { rows } = await pool.query(
        `SELECT * FROM memoria_aguardando
         WHERE UPPER(TRIM(referencia)) = UPPER(TRIM($1))
           AND status = 'aguardando_confirmacao'
         ORDER BY id DESC LIMIT 1`,
        [String(referencia).trim()]
    );

    return rows[0] || null;
}

async function enviarAvisoComprovativoUsado(sender, participante, usuarioTag, jaUsado) {
    const tagOriginal = jaUsado.usado_por || usuarioTag;
    const textoAviso =
        `❌ ${usuarioTag} *Comprovativo já utilizado!*\n\n` +
        `👤 Utilizado por: ${tagOriginal}\n` +
        `📅 Data: ${jaUsado.data_uso}\n\n` +
        `Este comprovativo não pode ser processado novamente.`;

    const mencoesAlvo = [...new Set([participante, jaUsado.sender].filter(Boolean))];

    try {
        await enviarMensagemTexto(sender, textoAviso, { mentions: mencoesAlvo });
    } catch {
        try {
            await enviarMensagemTexto(sender, textoAviso, { mentions: [participante].filter(Boolean) });
        } catch {
            await enviarMensagemTexto(sender, textoAviso);
        }
    }
}

async function processarMensagemRecebida(item) {
    const key = item?.key;
    const msgObj = item?.message;
    if (!key || !msgObj) return;

    const sender = key.remoteJid;
    const contextInfoMsg = obterContextInfoMensagem(msgObj, item);
    const participante = resolverParticipanteReal(item, key, contextInfoMsg);
    const isGroup = sender.endsWith('@g.us');

    if (key.fromMe) return;

    const numeroParticipante = extrairNumeroLimpo(participante);
    const usuarioTag = `@${numeroParticipante}`;
    const text = extrairTextoMensagem(msgObj);

    const sendMention = async (mensagem, mentionsExtra = []) => {
        const mencoes = [participante, ...mentionsExtra].filter(Boolean);
        await enviarMensagemTexto(sender, `${mensagem}\n\n${usuarioTag}`, {
            mentions: mencoes
        });
    };

    if (!isGroup) {
        await sendMention(
            `*CARO CLIENTE*\n\n` +
            `Eu sou apenas um robô que não consigo falar directamente.\n` +
            `Peço desculpa 🙏\n` +
            `Falem com ADM Oficial\n` +
            `Número: 258 85 867 4827`
        );
        return;
    }

    if (isGroup && sender !== GRUPO_PERMITIDO_ID) {
        return;
    }

    // Sessão .addcmd / .addfm
    if (sessoesAdmin[participante]) {
        const sessao = sessoesAdmin[participante];
        const grupoSessao = sessao.grupoId || sender;

        if (text.trim() === '.addfm') {
            let relatorio = `📊 **RELATÓRIO DA SESSÃO (.addfm)**\n\n`;
            relatorio += `👤 **Admin:** ${usuarioTag}\n`;
            relatorio += `🏷️ **Grupo ID:** \`${grupoSessao}\`\n`;
            relatorio += `🕒 **Total de alterações:** ${sessao.acoesRealizadas.length}\n\n`;

            if (sessao.acoesRealizadas.length === 0) {
                relatorio += `Nenhuma alteração efetuada.\n`;
            } else {
                sessao.acoesRealizadas.forEach((ac, index) => {
                    if (ac.tipo === 'adicao') {
                        relatorio += `${index + 1}. ➕ **Adicionado:** \`${ac.comando}\`\n   Resp: ${ac.resposta}\n`;
                    } else if (ac.tipo === 'exclusao') {
                        relatorio += `${index + 1}. 🗑️ **Excluído:** \`${ac.comando}\`\n`;
                    }
                });
            }

            await enviarMensagemTexto(grupoSessao, relatorio, { mentions: [participante], quotedKey: key });
            delete sessoesAdmin[participante];
            return;
        }

        if (sessao.step === 'escolher_acao') {
            if (text === '1') {
                sessao.step = 'aguardando_comando_add';
                await enviarMensagemTexto(grupoSessao, '✏️ Digite o nome do comando que deseja **adicionar** (exemplo: `.pix` ou `regras`):', { quotedKey: key });
                return;
            } else if (text === '2') {
                sessao.step = 'aguardando_comando_del';
                await enviarMensagemTexto(grupoSessao, '🗑️ Digite o nome do comando que deseja **excluir** (exemplo: `.pix` ou `Era 205`):', { quotedKey: key });
                return;
            } else {
                await enviarMensagemTexto(grupoSessao, '⚠️ Opção inválida. Responda apenas com **1** (Adicionar), **2** (Excluir) ou **.addfm** para sair.', { quotedKey: key });
                return;
            }
        }

        if (sessao.step === 'aguardando_comando_add') {
            sessao.comandoTemp = text.toLowerCase().trim();
            sessao.step = 'aguardando_resposta_add';
            await enviarMensagemTexto(grupoSessao, `📝 Agora digite a **resposta** que o comando \`${sessao.comandoTemp}\` deve enviar:`);
            return;
        }

        if (sessao.step === 'aguardando_resposta_add') {
            const comando = sessao.comandoTemp;
            const resposta = text;

            await pool.query(
                `INSERT INTO comandos_customizados (comando, grupo_id, resposta)
                 VALUES ($1, $2, $3)
                 ON CONFLICT (comando, grupo_id) DO UPDATE SET resposta = EXCLUDED.resposta`,
                [comando, grupoSessao, resposta]
            );

            sessao.acoesRealizadas.push({ tipo: 'adicao', comando, resposta });
            delete sessao.comandoTemp;
            sessao.step = 'escolher_acao';

            await enviarMensagemTexto(
                grupoSessao,
                `✅ Comando \`${comando}\` adicionado com sucesso para o grupo \`${grupoSessao}\`!\n\nDeseja realizar mais alguma ação?\n1️⃣ Adicionar outro comando\n2️⃣ Excluir um comando\n\n*(Ou digite \`.addfm\` para encerrar)*`,
                { quotedKey: key }
            );
            return;
        }

        if (sessao.step === 'aguardando_comando_del') {
            const comandoDel = text.toLowerCase().trim();

            await pool.query(
                'DELETE FROM comandos_customizados WHERE comando = $1 AND grupo_id = $2',
                [comandoDel, grupoSessao]
            );

            sessao.acoesRealizadas.push({ tipo: 'exclusao', comando: comandoDel });
            sessao.step = 'escolher_acao';

            await enviarMensagemTexto(
                grupoSessao,
                `🗑️ Comando \`${comandoDel}\` excluído com sucesso deste grupo!\n\nDeseja realizar mais alguma ação?\n1️⃣ Adicionar outro comando\n2️⃣ Excluir outro comando\n\n*(Ou digite \`.addfm\` para encerrar)*`,
                { quotedKey: key }
            );
            return;
        }
    }

    // Sessão .addtb
    if (sessoesTb[participante]) {
        const stb = sessoesTb[participante];

        if (stb.step === 'escolher_tabela') {
            const op = parseInt(text, 10);

            if (isNaN(op) || op < 1 || op > TABELAS_PERMITIDAS_ADDTB.length) {
                await enviarMensagemTexto(sender, `⚠️ Opção inválida. Responda com um número de 1 a ${TABELAS_PERMITIDAS_ADDTB.length}.`, { quotedKey: key });
                return;
            }

            stb.tabelaSelecionada = TABELAS_PERMITIDAS_ADDTB[op - 1];
            stb.step = 'informar_coluna1';
            await enviarMensagemTexto(
                sender,
                `📊 Tabela selecionada: *${stb.tabelaSelecionada}*\n\nDigite o nome da **primeira coluna** e o **valor** no formato:\n\`coluna=valor\``,
                { quotedKey: key }
            );
            return;
        }

        if (stb.step === 'informar_coluna1') {
            if (!text.includes('=')) {
                await enviarMensagemTexto(sender, '⚠️ Formato inválido! Use o formato `coluna=valor`.', { quotedKey: key });
                return;
            }

            const [col1, ...val1Parts] = text.split('=');
            stb.col1 = col1.trim();
            stb.val1 = val1Parts.join('=').trim();

            stb.step = 'deseja_coluna2';
            await enviarMensagemTexto(
                sender,
                `✅ Primeira coluna informada:\n*${stb.col1}*: \`${stb.val1}\`\n\nDeseja adicionar mais uma coluna nesta mesma linha?\n1️⃣ Sim\n2️⃣ Não`,
                { quotedKey: key }
            );
            return;
        }

        if (stb.step === 'deseja_coluna2') {
            if (text === '1') {
                stb.step = 'informar_coluna2';
                await enviarMensagemTexto(
                    sender,
                    `Digite o nome da **segunda coluna** e o **valor** no formato:\n\`coluna=valor\`\n\nExemplo: \`valor=15\``,
                    { quotedKey: key }
                );
                return;
            } else if (text === '2') {
                const payload = {};
                payload[stb.col1] = stb.val1;

                try {
                    await inserirDinamicoAddTb(stb.tabelaSelecionada, payload);
                    await enviarMensagemTexto(sender, `✅ Dados inseridos com sucesso na tabela *${stb.tabelaSelecionada}*!`, { quotedKey: key });
                } catch (err) {
                    await enviarMensagemTexto(sender, `❌ Erro ao inserir na tabela: ${err.message}`, { quotedKey: key });
                }
                delete sessoesTb[participante];
                return;
            } else {
                await enviarMensagemTexto(sender, '⚠️ Opção inválida. Digite 1 para Sim ou 2 para Não.', { quotedKey: key });
                return;
            }
        }

        if (stb.step === 'informar_coluna2') {
            if (!text.includes('=')) {
                await enviarMensagemTexto(sender, '⚠️ Formato inválido! Use o formato `coluna=valor`.', { quotedKey: key });
                return;
            }

            const [col2, ...val2Parts] = text.split('=');
            stb.col2 = col2.trim();
            stb.val2 = val2Parts.join('=').trim();

            const payload = {};
            payload[stb.col1] = stb.val1;
            payload[stb.col2] = stb.val2;

            try {
                await inserirDinamicoAddTb(stb.tabelaSelecionada, payload);
                await enviarMensagemTexto(sender, `✅ Registro adicionado com sucesso na tabela *${stb.tabelaSelecionada}*!`, { quotedKey: key });
            } catch (err) {
                await enviarMensagemTexto(sender, `❌ Erro ao inserir na tabela: ${err.message}`, { quotedKey: key });
            }

            delete sessoesTb[participante];
            return;
        }
    }

    // Moderação automática para não-admins no grupo
    if (isGroup) {
        const isAdmin = await verificarAdmin(sender, participante);

        if (!isAdmin) {
            const mentions = contextInfoMsg.mentionedJid || [];

            const mencionaGrupo =
                mentions.includes(sender) ||
                contextInfoMsg.isGroupJidMentioned === true ||
                text.includes('Este grupo foi mencionado') ||
                text.includes('@g.us');

            if (mencionaGrupo) {
                try {
                    await apagarMensagem(key);
                    await removerParticipanteGrupo(sender, participante);
                    await enviarMensagemTexto(
                        sender,
                        `❌ ${usuarioTag} foi removido(a) automaticamente por causa de mencionar o grupo!`,
                        { mentions: [participante] }
                    );
                } catch (err) {
                    console.log("Erro ao aplicar moderação de menção ao grupo:", err);
                }
                return;
            }

            const regexLink = /(https?:\/\/[^\s]+|www\.[^\s]+|[a-zA-Z0-9][-a-zA-Z0-9]{0,62}\.(com|net|org|edu|gov|mil|br|pt|mz|info|io|me|tk|ml|ga|cf|gq)\b)/i;

            if (regexLink.test(text)) {
                try {
                    await apagarMensagem(key);
                    await removerParticipanteGrupo(sender, participante);
                    await enviarMensagemTexto(
                        sender,
                        `❌ ${usuarioTag} foi removido(a) automaticamente por causa de mandar link e é proibido!`,
                        { mentions: [participante] }
                    );
                } catch (err) {
                    console.log("Erro ao aplicar moderação de link:", err);
                }
                return;
            }
        }
    }

    // Comandos administrativos iniciados com ponto (.)
    if (text.startsWith('.')) {
        if (!isGroup) {
            await enviarMensagemTexto(sender, '❌ Este comando só pode ser usado dentro de grupos.', { quotedKey: key });
            return;
        }

        const isAdminGeral = await verificarAdmin(sender, participante);
        if (!isAdminGeral) {
            await enviarMensagemTexto(sender, '❌ Não tens permissão para usar este comando.', { quotedKey: key });
            return;
        }

        const comandoInput = text.trim().toLowerCase();

        if (comandoInput === '.ver') {
            const infoData = obterPartesDataMaputo();
            const totalHojeMb = await buscarTotalMbDia(sender, infoData.dataDia);
            const top3Hoje = await buscarTopCompradores(sender, 'data_dia', infoData.dataDia);
            const mencoesVer = [...extrairMencoesTop3(top3Hoje)];

            let msgVer =
                `📈 *RESUMO DE COMPRAS (${infoData.dataDia})*\n` +
                `📦 *Total Comprado Hoje:* *${formatarMbLegivel(totalHojeMb)}*\n\n` +
                `🏆 *TOP 3 COMPRADORES DO DIA:*\n` +
                `${formatarListaTop3(top3Hoje, 'Sem compras hoje.')}\n\n`;

            if (infoData.isFimDoMes) {
                const top3Mes = await buscarTopCompradores(sender, 'mes_chave', infoData.mesChave);
                for (const m of extrairMencoesTop3(top3Mes)) {
                    if (!mencoesVer.includes(m)) mencoesVer.push(m);
                }
                msgVer += `🗓️ *FIM DO MÊS — TOP 3 COMPRADORES DO MÊS (${infoData.mesChave}):*\n` +
                          `${formatarListaTop3(top3Mes, 'Sem compras registadas no mês.')}`;
            } else if (infoData.isAposDuasSemanas) {
                msgVer += `⏳ *Ranking Semanal:* Após duas semanas no mês, não conta ranking semanal intermédio (apenas no fim do mês).`;
            } else if (infoData.isFimDeSemana) {
                const top3Semana = await buscarTopCompradores(sender, 'semana_chave', infoData.semanaChave);
                for (const m of extrairMencoesTop3(top3Semana)) {
                    if (!mencoesVer.includes(m)) mencoesVer.push(m);
                }
                msgVer += `📅 *FIM DE SEMANA — TOP 3 COMPRADORES DA SEMANA (${infoData.semanaChave}):*\n` +
                          `${formatarListaTop3(top3Semana, 'Sem compras registadas na semana.')}`;
            } else {
                msgVer += `📅 *Ranking Semanal:* Disponível no fim de semana (e no fim do mês para o ranking mensal).`;
            }

            await enviarMensagemTexto(sender, msgVer, { mentions: mencoesVer, quotedKey: key });
            return;
        }

        if (comandoInput === '.link') {
            try {
                const linkGrupo = await obterLinkConviteGrupo(sender);
                if (!linkGrupo) {
                    await enviarMensagemTexto(
                        sender,
                        '❌ Não foi possível obter o link do grupo. Verifique se o bot é administrador.',
                        { quotedKey: key }
                    );
                    return;
                }

                const msgLink =
                    `🔗 *LINK DO GRUPO*\n\n` +
                    `Copie e partilhe o link abaixo:\n` +
                    `${linkGrupo}`;

                await enviarMensagemTexto(sender, msgLink, { quotedKey: key });
            } catch (errLink) {
                console.log("Erro ao obter link do grupo:", errLink);
                await enviarMensagemTexto(
                    sender,
                    '❌ Erro ao buscar o link do grupo. Confirme se o bot tem permissão de admin para gerar convite.',
                    { quotedKey: key }
                );
            }
            return;
        }

        if (comandoInput === '.limparfilas') {
            let totalRemovidos = 0;

            for (const tabFila of TABELAS_FILA) {
                try {
                    const resDel = await pool.query(
                        `DELETE FROM ${tabFila} WHERE status = 'pendente'`
                    );
                    totalRemovidos += resDel.rowCount || 0;
                } catch {
                    // ignora tabela caso não exista
                }
            }

            await enviarMensagemTexto(
                sender,
                `🧹 *Filas pendentes limpas!* (${totalRemovidos} pedido(s) pendente(s) removido(s)).`,
                { quotedKey: key }
            );
            return;
        }

        if (comandoInput.startsWith('.limparfila')) {
            const matchLimpar = comandoInput.match(/^\.limparfila(\d+)$/);
            if (!matchLimpar) {
                await enviarMensagemTexto(
                    sender,
                    '⚠️ Formato inválido! Use `.limparfila1` (ou o número da posição na fila, ex: `.limparfila2`).',
                    { quotedKey: key }
                );
                return;
            }

            const posicaoSolicitada = parseInt(matchLimpar[1], 10);
            if (!Number.isInteger(posicaoSolicitada) || posicaoSolicitada < 1) {
                await enviarMensagemTexto(sender, '⚠️ Informe uma posição válida (a partir de 1).', { quotedKey: key });
                return;
            }

            const itensPendentes = await listarItensPendentesFilaOrdenados();
            if (posicaoSolicitada > itensPendentes.length) {
                await enviarMensagemTexto(
                    sender,
                    `⚠️ Não existe nenhum pedido pendente na posição *${posicaoSolicitada}* da fila (total pendente: *${itensPendentes.length}*).`,
                    { quotedKey: key }
                );
                return;
            }

            const itemAlvo = itensPendentes[posicaoSolicitada - 1];

            try {
                await pool.query(
                    `DELETE FROM ${itemAlvo.tabela} WHERE id = $1`,
                    [itemAlvo.id]
                );

                await enviarMensagemTexto(
                    sender,
                    `🧹 *Posição ${posicaoSolicitada} da fila removida!*\n📱 Número: ${itemAlvo.telefone || 'N/A'}\n📦 Pacote: ${itemAlvo.pacote || 'N/A'}`,
                    { quotedKey: key }
                );
            } catch (errLimparItem) {
                console.log("Erro ao remover item da fila:", errLimparItem);
                await enviarMensagemTexto(
                    sender,
                    `❌ Erro ao remover a posição ${posicaoSolicitada} da fila.`,
                    { quotedKey: key }
                );
            }
            return;
        }

        if (comandoInput === '.fila') {
            let nomeGrupo = 'NET BARATOS ON 24h';
            try {
                const metaGrupo = await obterMetadadosGrupo(sender);
                nomeGrupo =
                    metaGrupo?.subject ||
                    metaGrupo?.data?.subject ||
                    metaGrupo?.groupMetadata?.subject ||
                    nomeGrupo;
            } catch {
                // mantém nome padrão caso não consiga ler metadados
            }

            const pendentesRaw = await listarItensPendentesFilaOrdenados();
            const itensFila = pendentesRaw.map(r => {
                const telLimpo = String(r.telefone || '').replace(/\D/g, '');
                const telMascarado = telLimpo.length >= 6
                    ? `${telLimpo.slice(0, 2)} *** ${telLimpo.slice(-3)}`
                    : (r.telefone || 'N/A');

                const criadoMs = r.criado_em ? new Date(r.criado_em).getTime() : Date.now();
                const segDecorridos = Math.max(0, Math.floor((Date.now() - criadoMs) / 1000));
                const minDec = Math.floor(segDecorridos / 60);
                const segRest = segDecorridos % 60;
                const tempoEspera = segDecorridos < 5 ? '-' : `${minDec}M ${segRest}S`;

                return {
                    telefoneMascarado: telMascarado,
                    pacote: r.pacote || 'N/A',
                    tempoEspera
                };
            });

            let totalAguardando = 0;
            try {
                const { rows: agRows } = await pool.query(
                    `SELECT COUNT(*)::int AS total FROM memoria_aguardando WHERE status = 'aguardando_confirmacao'`
                );
                totalAguardando = agRows[0]?.total || 0;
            } catch {
                totalAguardando = 0;
            }

            const dataHoraPainel = new Date().toLocaleString('pt-PT', {
                timeZone: 'Africa/Maputo',
                day: '2-digit',
                month: '2-digit',
                year: 'numeric',
                hour: '2-digit',
                minute: '2-digit'
            }).replace(',', '');

            const base64Png = gerarImagemPainelFilaBase64({
                dataHora: dataHoraPainel,
                nomeGrupo,
                totalNaFila: itensFila.length,
                totalAEnviar: 0,
                totalAguardando,
                itens: itensFila
            });

            await enviarImagemSemLegenda(sender, base64Png, { quotedKey: key });
            return;
        }

        if (comandoInput.startsWith('.ativafila') || comandoInput.startsWith('.desativafila') || comandoInput.startsWith('.onfila')) {
            const matchNum = comandoInput.match(/\d+/);
            if (!matchNum) {
                await enviarMensagemTexto(sender, '⚠️ Especifica o número da fila (ex: `.ativafila1`, `.desativafila1`, `.onfila1`).', { quotedKey: key });
                return;
            }
            const numFila = matchNum[0];
            const nomeTabelaAlvo = `fila_macrodroid_${numFila}`;

            if (!TABELAS_FILA.includes(nomeTabelaAlvo)) {
                await enviarMensagemTexto(sender, '⚠️ Fila inválida. Use um número de 1 a 9.', { quotedKey: key });
                return;
            }

            if (comandoInput.startsWith('.ativafila')) {
                memoriaFilas[nomeTabelaAlvo] = true;
                await pool.query(
                    `INSERT INTO config_filas (nome_tabela, ativa)
                     VALUES ($1, TRUE)
                     ON CONFLICT (nome_tabela) DO UPDATE SET ativa = TRUE`,
                    [nomeTabelaAlvo]
                );
                await enviarMensagemTexto(sender, `✅ Fila ${numFila} (*${nomeTabelaAlvo}*) ATIVADA com sucesso!`, { quotedKey: key });
                return;
            }

            if (comandoInput.startsWith('.desativafila')) {
                memoriaFilas[nomeTabelaAlvo] = false;
                await pool.query(
                    `INSERT INTO config_filas (nome_tabela, ativa)
                     VALUES ($1, FALSE)
                     ON CONFLICT (nome_tabela) DO UPDATE SET ativa = FALSE`,
                    [nomeTabelaAlvo]
                );
                await enviarMensagemTexto(sender, `🔴 Fila ${numFila} (*${nomeTabelaAlvo}*) DESATIVADA com sucesso!`, { quotedKey: key });
                return;
            }

            if (comandoInput.startsWith('.onfila')) {
                const statusAtual = memoriaFilas[nomeTabelaAlvo] === true;

                let totalPendentes = 0;
                try {
                    const resCount = await pool.query(
                        `SELECT COUNT(*)::int AS total FROM ${nomeTabelaAlvo} WHERE status = 'pendente'`
                    );
                    totalPendentes = resCount.rows[0]?.total || 0;
                } catch {
                    totalPendentes = 0;
                }

                await enviarMensagemTexto(
                    sender,
                    `📊 **STATUS DA FILA ${numFila}**\n\n📌 Tabela: \`${nomeTabelaAlvo}\`\n⚡ Estado: ${statusAtual ? '🟢 ATIVA' : '🔴 DESATIVA'}\n📦 Pedidos pendentes: ${totalPendentes}`,
                    { quotedKey: key }
                );
                return;
            }
        }

        const comandoInputOriginal = text.trim();

        if (comandoInputOriginal === '.confirmar' || comandoInputOriginal.startsWith('.confirmar ')) {
            const quotedMsg = contextInfoMsg?.quotedMessage;
            const clienteSender = contextInfoMsg?.participantPn || contextInfoMsg?.participant;

            if (!quotedMsg) {
                await sendMention(`⚠️ *Responda/cite a mensagem do comprovativo* usando o comando \`.confirmar\` para validar.`);
                return;
            }

            const textoCitado = extrairTextoMensagem(quotedMsg);

            if (!textoCitado.includes("Confirmado") && !textoCitado.includes("ID da transacao")) {
                await sendMention(`❌ *A mensagem citada não contém um comprovativo válido!*`);
                return;
            }

            const refConfirmada = extrairReferenciaComprovativo(textoCitado);

            let valorConfirmado = 0;
            const matchValor = textoCitado.match(/(\d+(\.\d+)?)\s*MT/i);
            if (matchValor) {
                valorConfirmado = parseFloat(matchValor[1]);
            }

            let numeroVodacom = null;
            const linhas = textoCitado.split(/\r?\n/).map(l => l.trim()).filter(l => l.length > 0);

            if (linhas.length > 1) {
                const ultimaLinha = linhas[linhas.length - 1].replace(/\D/g, '');
                if (ultimaLinha.length === 9 && (ultimaLinha.startsWith('84') || ultimaLinha.startsWith('85'))) {
                    numeroVodacom = ultimaLinha;
                }
            }

            const jaUsadoConf = await buscarRegistoComprovativoUsado(refConfirmada);

            if (jaUsadoConf) {
                await enviarAvisoComprovativoUsado(sender, participante, usuarioTag, jaUsadoConf);
                return;
            }

            const resTxExistente = await pool.query(
                'SELECT * FROM transecoes_pendentes WHERE referencia = $1 LIMIT 1',
                [refConfirmada]
            );
            const txExistente = resTxExistente.rows[0];

            if (!txExistente) {
                await pool.query(
                    'INSERT INTO transecoes_pendentes (referencia, valor, status) VALUES ($1, $2, $3)',
                    [refConfirmada, valorConfirmado, numeroVodacom ? 'processado' : 'em_uso']
                );
            } else {
                await pool.query(
                    'UPDATE transecoes_pendentes SET status = $1 WHERE id = $2',
                    [numeroVodacom ? 'processado' : 'em_uso', txExistente.id]
                );
            }

            const clienteAlvo = clienteSender || participante;

            if (numeroVodacom) {
                const dataUsoAgora = new Date().toLocaleString('pt-PT', { timeZone: 'Africa/Maputo' });
                await pool.query(
                    `INSERT INTO memoria_aguardando (sender, valor, referencia, status, usado_por, data_uso)
                     VALUES ($1, $2, $3, 'usado', $4, $5)`,
                    [
                        clienteAlvo,
                        valorConfirmado,
                        refConfirmada,
                        `@${extrairNumeroLimpo(clienteAlvo)}`,
                        dataUsoAgora
                    ]
                );

                const pacoteIdentificado = await identificarEProcessarPacote(valorConfirmado, null);
                await registarCompraCliente(clienteAlvo, numeroVodacom, pacoteIdentificado.megas, refConfirmada, sender);

                if (!pacoteIdentificado.encontradoNaTabela) {
                    await enviarMensagemTexto(
                        sender,
                        `${montarAvisoValorForaTabela(valorConfirmado)}\n\n@${extrairNumeroLimpo(clienteAlvo)}`,
                        { mentions: [clienteAlvo] }
                    );
                    return;
                }

                if (pacoteIdentificado.tipo !== 'normal') {
                    let tituloMsg = "📦 *PACOTE PROCESSADO*";
                    if (pacoteIdentificado.tipo === 'diamante') tituloMsg = "💎 *PACOTE DIAMANTE PROCESSADO*";
                    else if (pacoteIdentificado.tipo === 'mensal') tituloMsg = "📅 *PACOTE MENSAL PROCESSADO*";
                    else if (pacoteIdentificado.tipo === 'semanal') tituloMsg = "📆 *PACOTE SEMANAL PROCESSADO*";

                    const msgManual = `${tituloMsg}\n\n✅ Seu pacote foi enviado para processamento!\n\n📱 Número: ${numeroVodacom}\n📦 Pacote: ${pacoteIdentificado.megas}\n💰 Referência: ${refConfirmada}`;

                    await enviarMensagemTexto(sender, `${msgManual}\n\n@${extrairNumeroLimpo(clienteAlvo)}`, { mentions: [clienteAlvo] });
                    return;
                }

                await inserirNaFilaAtiva({
                    telefone: numeroVodacom,
                    pacote: pacoteIdentificado.megas,
                    status: 'pendente',
                    sender: clienteAlvo,
                    referencia: refConfirmada,
                    grupo_id: sender
                });

                const msg = `✅ *Pedido Recebido!*\n\n💰 *Referência:* ${refConfirmada}\n📊 *Megas:* ${pacoteIdentificado.megas}\n📱 *Número:* ${numeroVodacom}\n\n_⏳Processando... Aguarde enquanto o Sistema executa a transferência_`;
                await sendMention(msg, [clienteAlvo]);
                return;
            }

            await pool.query(
                `INSERT INTO memoria_aguardando (sender, valor, referencia, status)
                 VALUES ($1, $2, $3, 'pendente')`,
                [clienteAlvo, valorConfirmado, refConfirmada]
            );

            const clienteTag = `@${extrairNumeroLimpo(clienteAlvo)}`;
            await enviarMensagemTexto(
                sender,
                `✅ *Comprovativo Aprovado Manualmente pelo Admin!*\n\n💰 *Referência:* ${refConfirmada}\n👤 *Cliente:* ${clienteTag}\n\nEnvie o número Vodacom agora para concluir.`,
                { mentions: [clienteAlvo] }
            );
            return;
        }

        if (comandoInput.startsWith('.ban')) {
            let alvoBan = contextInfoMsg?.participantPn || contextInfoMsg?.participant;

            if (!alvoBan) {
                const mentions = contextInfoMsg?.mentionedJid || [];
                if (mentions.length > 0) {
                    alvoBan = mentions[0];
                }
            }

            if (!alvoBan) {
                const partesBan = text.trim().split(/\s+/);
                const numManual = partesBan.slice(1).join('').replace(/\D/g, '');
                if (numManual.length >= 8) {
                    alvoBan = numManual;
                }
            }

            if (!alvoBan) {
                await enviarMensagemTexto(sender, '⚠️ Responda à mensagem da pessoa ou mencione-a junto com `.ban` para removê-la.', { quotedKey: key });
                return;
            }

            try {
                await removerParticipanteGrupo(sender, alvoBan);
                await enviarMensagemTexto(
                    sender,
                    `🔨 O membro @${extrairNumeroLimpo(alvoBan)} foi banido(a) do grupo por ordem de um administrador.`,
                    { mentions: [alvoBan] }
                );
            } catch (errBan) {
                console.log("Erro ao banir participante:", errBan);
                await enviarMensagemTexto(
                    sender,
                    `❌ Erro ao tentar banir o membro. Verifique se o bot possui privilégios de administrador.\n(${errBan?.message || 'Erro Evolution API'})`,
                    { quotedKey: key }
                );
            }
            return;
        }

        if (comandoInput === '.grupo f') {
            try {
                await alterarConfigGrupo(sender, 'announcement');
                await enviarMensagemTexto(sender, '🤖 GRUPO FECHADO🔒', { quotedKey: key });
            } catch {
                await enviarMensagemTexto(sender, '❌ Erro ao tentar fechar o grupo. Certifique-se de que o bot é administrador.', { quotedKey: key });
            }
            return;
        }

        if (comandoInput === '.grupo a') {
            try {
                await alterarConfigGrupo(sender, 'not_announcement');
                const metadata = await obterMetadadosGrupo(sender);
                const lista = metadata?.participants || metadata?.data?.participants || [];
                const allParticipants = lista.map(p => p.id || p.jid).filter(Boolean);

                await enviarMensagemTexto(sender, '🤖 GRUPO ABERTO 🔓', { mentions: allParticipants });
            } catch {
                await enviarMensagemTexto(sender, '❌ Erro ao tentar abrir o grupo. Certifique-se de que o bot é administrador.', { quotedKey: key });
            }
            return;
        }

        if (comandoInput === '.addcmd') {
            sessoesAdmin[participante] = {
                step: 'escolher_acao',
                grupoId: sender,
                acoesRealizadas: []
            };

            await enviarMensagemTexto(
                sender,
                '🛠️ **Gestão de Comandos**\n\nO que deseja fazer?\n1️⃣ Quero adicionar novo comando\n2️⃣ Quero excluir\n\n*(Responda com 1 ou 2)*',
                { quotedKey: key }
            );
            return;
        }

        if (comandoInput === '.addfm') {
            const sessao = sessoesAdmin[participante];
            if (!sessao) {
                await enviarMensagemTexto(sender, '⚠️ Não tem nenhum processo ativo. Digite `.addcmd` primeiro.', { quotedKey: key });
                return;
            }

            const grupoSessao = sessao.grupoId || sender;
            let relatorio = `📊 **RELATÓRIO DA SESSÃO (.addfm)**\n\n`;
            relatorio += `👤 **Admin:** ${usuarioTag}\n`;
            relatorio += `🏷️ **Grupo ID:** \`${grupoSessao}\`\n`;
            relatorio += `🕒 **Total de alterações:** ${sessao.acoesRealizadas.length}\n\n`;

            if (sessao.acoesRealizadas.length === 0) {
                relatorio += `Nenhuma alteração efetuada.\n`;
            } else {
                sessao.acoesRealizadas.forEach((ac, index) => {
                    if (ac.tipo === 'adicao') {
                        relatorio += `${index + 1}. ➕ **Adicionado:** \`${ac.comando}\`\n   Resp: ${ac.resposta}\n`;
                    } else if (ac.tipo === 'exclusao') {
                        relatorio += `${index + 1}. 🗑️ **Excluído:** \`${ac.comando}\`\n`;
                    }
                });
            }

            await enviarMensagemTexto(grupoSessao, relatorio, { mentions: [participante], quotedKey: key });
            delete sessoesAdmin[participante];
            return;
        }

        if (comandoInput === '.addtb') {
            sessoesTb[participante] = {
                step: 'escolher_tabela'
            };

            const msgTabelas =
                `📋 **ADICIONAR DADOS NO BANCO (.addtb)**\n\nEscolha a tabela que deseja modificar:\n\n` +
                `1️⃣ \`tabela_precos\`\n2️⃣ \`semanais\`\n3️⃣ \`mensais\`\n4️⃣ \`diamantes\`\n` +
                `5️⃣ \`comandos_customizados\`\n6️⃣ \`transecoes_pendentes\`\n7️⃣ \`fila_macrodroid\`\n` +
                `8️⃣ \`memoria_aguardando\`\n9️⃣ \`pagamentos\`\n🔟 \`vendas_clientes\``;

            await enviarMensagemTexto(sender, msgTabelas, { quotedKey: key });
            return;
        }

        if (text.toLowerCase().startsWith('.comprar')) {
            const partes = text.trim().split(/\s+/);

            if (partes.length < 3) {
                await sendMention(`❌ *Formato inválido!*\nUse: \`.comprar [pacote] [numero]\` ou \`.comprar [pacote] [numero] [referencia]\``);
                return;
            }

            const pacoteSolicitado = partes[1].toLowerCase();
            const telefoneSolicitado = partes[2];

            if (!/^\d{9}$/.test(telefoneSolicitado) || !/^8[45]/.test(telefoneSolicitado)) {
                await sendMention(`❌ *Número de telefone inválido!* Deve ter 9 dígitos e começar por 84 ou 85.`);
                return;
            }

            let referenciaInformada = null;
            const refIndex = partes.findIndex(p => p.toLowerCase() === 'ref:' || p.toLowerCase() === 'ref');
            if (refIndex !== -1 && partes[refIndex + 1]) {
                referenciaInformada = partes[refIndex + 1];
            } else if (partes.length >= 4 && !partes[3].toLowerCase().startsWith('ref')) {
                referenciaInformada = partes[3];
            }

            let referenciaFinal = referenciaInformada;
            let transacaoReal = null;

            if (referenciaFinal) {
                referenciaFinal = referenciaFinal.replace(/\.$/, "").trim();

                const resTx = await pool.query(
                    `SELECT * FROM transecoes_pendentes WHERE referencia = $1 AND status = 'pendente' LIMIT 1`,
                    [referenciaFinal]
                );
                transacaoReal = resTx.rows[0];

                if (!transacaoReal) {
                    await sendMention(`❌ *Referência inválida ou já processada!* Verifique o código enviado.`);
                    return;
                }
            } else {
                referenciaFinal = 'ADM' + Date.now();
            }

            const pacoteIdentificado = await identificarEProcessarPacote(null, pacoteSolicitado);
            const dataHoraAtual = new Date().toLocaleString('pt-PT', { timeZone: 'Africa/Maputo' });

            if (transacaoReal) {
                await pool.query(
                    `UPDATE transecoes_pendentes SET status = 'processado' WHERE id = $1`,
                    [transacaoReal.id]
                );
            } else {
                await pool.query(
                    `INSERT INTO transecoes_pendentes (referencia, valor, status) VALUES ($1, $2, 'processado')`,
                    [referenciaFinal, pacoteIdentificado.valor]
                );
            }

            await pool.query(
                `INSERT INTO memoria_aguardando (sender, valor, referencia, status, usado_por, data_uso)
                 VALUES ($1, $2, $3, 'usado', $4, $5)`,
                [
                    participante,
                    pacoteIdentificado.valor,
                    referenciaFinal,
                    usuarioTag,
                    dataHoraAtual
                ]
            );

            if (!pacoteIdentificado.encontradoNaTabela) {
                await registarCompraCliente(participante, telefoneSolicitado, 'N/A', referenciaFinal, sender);
                await sendMention(montarAvisoValorForaTabela(pacoteIdentificado.valor));
                return;
            }

            if (pacoteIdentificado.tipo !== 'normal') {
                await registarCompraCliente(participante, telefoneSolicitado, pacoteIdentificado.megas, referenciaFinal, sender);

                let tituloMsg = "📦 *PACOTE PROCESSADO*";
                if (pacoteIdentificado.tipo === 'diamante') tituloMsg = "💎 *PACOTE DIAMANTE PROCESSADO*";
                else if (pacoteIdentificado.tipo === 'mensal') tituloMsg = "📅 *PACOTE MENSAL PROCESSADO*";
                else if (pacoteIdentificado.tipo === 'semanal') tituloMsg = "📆 *PACOTE SEMANAL PROCESSADO*";

                const msgManual = `${tituloMsg}\n\n✅ Seu pacote foi enviado para processamento!\n\n📱 Número: ${telefoneSolicitado}\n📦 Pacote: ${pacoteIdentificado.megas}\n💰 Referência: ${referenciaFinal}`;

                await enviarMensagemTexto(sender, `${msgManual}\n\n${usuarioTag}`, { mentions: [participante] });
                return;
            }

            await inserirNaFilaAtiva({
                telefone: telefoneSolicitado,
                pacote: pacoteIdentificado.megas,
                status: 'pendente',
                sender: participante,
                referencia: referenciaFinal,
                grupo_id: sender
            });

            const msgSucessoComprar =
                `✅ *PEDIDO CRIADO COM SUCESSO!*\n\n` +
                `💰 Referência: ${referenciaFinal}\n` +
                `📊 Megas: ${pacoteIdentificado.megas}\n` +
                `📱 Número: ${telefoneSolicitado}\n` +
                `📍 Grupo: Vendas de Megas\n\n` +
                `🔄 Pedido registrado e aguardando processamento.\n` +
                `🕒 ${dataHoraAtual}`;

            await sendMention(msgSucessoComprar);
            return;
        }

        return;
    }

    // Bloqueio de imagem e áudio para não-admins no grupo
    const isImage = !!(
        msgObj.imageMessage ||
        contextInfoMsg?.quotedMessage?.imageMessage ||
        (msgObj.documentMessage?.mimetype && msgObj.documentMessage.mimetype.startsWith('image/'))
    );

    const isAudio = !!(msgObj.audioMessage || msgObj.voiceMessage);

    if ((isImage || isAudio) && isGroup) {
        const isAdminMidia = await verificarAdmin(sender, participante);
        if (!isAdminMidia) {
            try {
                await apagarMensagem(key);

                const mensagemAviso = isImage
                    ? `❌ Processamento de imagens desactivado \n📄 Solicitamos que o comprovante seja enviado em texto.`
                    : `❌ Processamento de áudios desactivado \n📄 Solicitamos que o comprovante seja enviado em texto.`;

                await enviarMensagemTexto(sender, `${mensagemAviso}\n\n${usuarioTag}`, {
                    mentions: [participante]
                });
            } catch (err) {
                console.log("Erro ao apagar multimédia (imagem/áudio):", err);
            }
            return;
        }
    }

    if (text.toLowerCase().includes('movitel')) {
        await sendMention(
            `🚨 *CARO CLIENTE* 🚨\n` +
            `❌ Não vendemos megas da Movitel.\n` +
            `✅ Trabalhamos apenas com Vodacom. 📱🔴\n` +
            `Obrigado pela compreensão! 🙏`
        );
        return;
    }

    // Validação de comprovativo
    if (text.includes("Confirmado") || text.includes("ID da transacao")) {
        let numDestino = null;
        if (text.includes("ID da transacao")) {
            const matchEmola = text.match(/para\s+conta\s+(\d+)/i);
            if (matchEmola) numDestino = matchEmola[1];
        } else if (text.includes("Confirmado")) {
            const matchMpesa = text.match(/para\s+(\d+)\s*-/i);
            if (matchMpesa) numDestino = matchMpesa[1];
        }

        if (numDestino) {
            const numSemPrefixo = numDestino.replace(/^258/, '');
            const resPag = await pool.query(
                'SELECT * FROM pagamentos WHERE numero = $1 OR numero = $2 OR numero = $3 LIMIT 1',
                [numDestino, numSemPrefixo, `258${numSemPrefixo}`]
            );

            if (resPag.rows.length === 0) {
                await enviarMensagemTexto(
                    sender,
                    `❌ ${usuarioTag} *Comprovativo Rejeitado!*\n\n⚠️ O número de destino (\`${numDestino}\`) não consta nas contas autorizadas.`,
                    { mentions: [participante] }
                );
                return;
            }
        }

        const referencia = extrairReferenciaComprovativo(text);
        const numeroVodacom = extrairTelefoneComprovativo(text);

        const jaUsado = await buscarRegistoComprovativoUsado(referencia);

        if (jaUsado) {
            await enviarAvisoComprovativoUsado(sender, participante, usuarioTag, jaUsado);
            return;
        }

        const resTransacao = await pool.query(
            `SELECT * FROM transecoes_pendentes WHERE UPPER(TRIM(referencia)) = UPPER(TRIM($1)) AND status = 'pendente' LIMIT 1`,
            [referencia]
        );
        const transacaoReal = resTransacao.rows[0];

        if (!transacaoReal) {
            await pool.query(`ALTER TABLE memoria_aguardando ADD COLUMN IF NOT EXISTS telefone TEXT;`);
            await pool.query(`ALTER TABLE memoria_aguardando ADD COLUMN IF NOT EXISTS pacote TEXT;`);
            await pool.query(`ALTER TABLE memoria_aguardando ADD COLUMN IF NOT EXISTS grupo_id TEXT;`);
            await pool.query(`ALTER TABLE memoria_aguardando ADD COLUMN IF NOT EXISTS enviado_em BIGINT;`);

            const jaEmEspera = await buscarRegistoAguardandoConfirmacao(referencia);

            if (jaEmEspera) {
                const tempoTexto = formatarTempoDecorrido(jaEmEspera.enviado_em);
                const msgJaEnviado =
                    `⏳ ${usuarioTag} *Comprovativo já enviado!*\n\n` +
                    `Você já enviou este comprovativo *${tempoTexto}*.\n` +
                    `💰 *Referência:* ${referencia}\n\n` +
                    `Aguarde — assim que o sistema confirmar o teu pagamento, serás notificado!`;

                try {
                    await enviarMensagemTexto(sender, msgJaEnviado, { mentions: [participante] });
                } catch {
                    await enviarMensagemTexto(sender, msgJaEnviado);
                }
                return;
            }

            const valorExtraido = extrairValorComprovativo(text);
            const pacotePrevisto = await identificarEProcessarPacote(valorExtraido || null, null);
            const agoraMs = Date.now();
            const dataHoraRegisto = new Date(agoraMs).toLocaleString('pt-PT', { timeZone: 'Africa/Maputo' });

            await pool.query(
                `INSERT INTO memoria_aguardando (sender, valor, referencia, status, usado_por, data_uso, telefone, pacote, grupo_id, enviado_em)
                 VALUES ($1, $2, $3, 'aguardando_confirmacao', $4, $5, $6, $7, $8, $9)`,
                [
                    participante,
                    valorExtraido || pacotePrevisto.valor || 0,
                    referencia,
                    usuarioTag,
                    dataHoraRegisto,
                    numeroVodacom,
                    pacotePrevisto.megas,
                    sender,
                    agoraMs
                ]
            );

            const valorTexto = valorExtraido || pacotePrevisto.valor || 0;
            const msgAguardando =
                `⏳ *AGUARDANDO MENSAGEM DE CONFIRMAÇÃO*\n\n` +
                `💰 Referência: ${referencia}\n` +
                `📊 Megas: ${pacotePrevisto.megas}\n` +
                `📱 Número: ${numeroVodacom || 'Aguardando número'}\n` +
                `💳 Valor: ${valorTexto}MT\n\n` +
                `📨 A mensagem de confirmação ainda não foi recebida no sistema.\n` +
                `🔄 Verificação automática ativa - você será notificado quando confirmado!\n` +
                `⏰ ${dataHoraRegisto}\n\n` +
                `${usuarioTag}`;

            try {
                await enviarMensagemTexto(sender, msgAguardando, { mentions: [participante] });
            } catch {
                await enviarMensagemTexto(sender, msgAguardando);
            }
            return;
        }

        if (numeroVodacom) {
            const dataUsoAtual = new Date().toLocaleString('pt-PT', { timeZone: 'Africa/Maputo' });
            await pool.query(
                `INSERT INTO memoria_aguardando (sender, valor, referencia, status, usado_por, data_uso)
                 VALUES ($1, $2, $3, 'usado', $4, $5)`,
                [
                    participante,
                    transacaoReal.valor,
                    referencia,
                    usuarioTag,
                    dataUsoAtual
                ]
            );

            await pool.query(
                `UPDATE transecoes_pendentes SET status = 'processado' WHERE id = $1`,
                [transacaoReal.id]
            );

            const pacoteIdentificado = await identificarEProcessarPacote(transacaoReal.valor, null);

            if (!pacoteIdentificado.encontradoNaTabela) {
                await registarCompraCliente(participante, numeroVodacom, 'N/A', referencia, sender);
                await sendMention(montarAvisoValorForaTabela(transacaoReal.valor));
                return;
            }

            if (pacoteIdentificado.tipo !== 'normal') {
                await registarCompraCliente(participante, numeroVodacom, pacoteIdentificado.megas, referencia, sender);

                let tituloMsg = "📦 *PACOTE PROCESSADO*";
                if (pacoteIdentificado.tipo === 'diamante') tituloMsg = "💎 *PACOTE DIAMANTE PROCESSADO*";
                else if (pacoteIdentificado.tipo === 'mensal') tituloMsg = "📅 *PACOTE MENSAL PROCESSADO*";
                else if (pacoteIdentificado.tipo === 'semanal') tituloMsg = "📆 *PACOTE SEMANAL PROCESSADO*";

                const msgManual = `${tituloMsg}\n\n✅ Seu pacote foi enviado para processamento!\n\n📱 Número: ${numeroVodacom}\n📦 Pacote: ${pacoteIdentificado.megas}\n💰 Referência: ${referencia}`;

                await enviarMensagemTexto(sender, `${msgManual}\n\n${usuarioTag}`, { mentions: [participante] });
                return;
            }

            await inserirNaFilaAtiva({
                telefone: numeroVodacom,
                pacote: pacoteIdentificado.megas,
                status: 'pendente',
                sender: participante,
                referencia: referencia,
                grupo_id: sender
            });

            const msg = `✅ *Pedido Recebido!*\n\n💰 *Referência:* ${referencia}\n📊 *Megas:* ${pacoteIdentificado.megas}\n📱 *Número:* ${numeroVodacom}\n\n_⏳Processando... Aguarde enquanto o Sistema executa a transferência_`;
            await sendMention(msg);
            return;
        }

        await pool.query(
            `INSERT INTO memoria_aguardando (sender, valor, referencia, status)
             VALUES ($1, $2, $3, 'pendente')`,
            [participante, transacaoReal.valor, referencia]
        );

        await pool.query(
            `UPDATE transecoes_pendentes SET status = 'em_uso' WHERE id = $1`,
            [transacaoReal.id]
        );

        await sendMention(`✅ *Comprovativo aprovado!*\nEnvie o número Vodacom agora para concluir.`);
        return;
    }

    // Captura de número Vodacom após comprovativo pendente
    const numeroLimpoText = text.replace(/\D/g, '');

    if (numeroLimpoText.length >= 8 && numeroLimpoText.length <= 9) {
        const resMem = await pool.query(
            `SELECT * FROM memoria_aguardando
             WHERE sender = $1 AND status = 'pendente'
             ORDER BY id DESC LIMIT 1`,
            [participante]
        );
        const mem = resMem.rows[0];

        if (!mem) {
            await sendMention(`*Envie comprovativo*`);
            return;
        }

        const isVodacom = numeroLimpoText.length === 9 && /^8[45]/.test(numeroLimpoText);

        if (!isVodacom) {
            await sendMention(
                `❌ *Número Inválido!*\n` +
                `Vendemos apenas Megas da Vodacom.\n` +
                `Por favor, envie um número da Vodacom que comece por 84 ou 85 para receber os dados.`
            );
            return;
        }

        const dataUsoAtual = new Date().toLocaleString('pt-PT', { timeZone: 'Africa/Maputo' });
        await pool.query(
            `UPDATE memoria_aguardando
             SET status = 'usado', usado_por = $1, data_uso = $2
             WHERE id = $3`,
            [usuarioTag, dataUsoAtual, mem.id]
        );

        await pool.query(
            `UPDATE transecoes_pendentes SET status = 'processado' WHERE referencia = $1`,
            [mem.referencia]
        );

        const pacoteIdentificado = await identificarEProcessarPacote(mem.valor, null);

        if (!pacoteIdentificado.encontradoNaTabela) {
            await registarCompraCliente(participante, numeroLimpoText, 'N/A', mem.referencia, sender);
            await sendMention(montarAvisoValorForaTabela(mem.valor));
            return;
        }

        if (pacoteIdentificado.tipo !== 'normal') {
            await registarCompraCliente(participante, numeroLimpoText, pacoteIdentificado.megas, mem.referencia, sender);

            let tituloMsg = "📦 *PACOTE PROCESSADO*";
            if (pacoteIdentificado.tipo === 'diamante') tituloMsg = "💎 *PACOTE DIAMANTE PROCESSADO*";
            else if (pacoteIdentificado.tipo === 'mensal') tituloMsg = "📅 *PACOTE MENSAL PROCESSADO*";
            else if (pacoteIdentificado.tipo === 'semanal') tituloMsg = "📆 *PACOTE SEMANAL PROCESSADO*";

            const msgManual = `${tituloMsg}\n\n✅ Seu pacote foi enviado para processamento!\n\n📱 Número: ${numeroLimpoText}\n📦 Pacote: ${pacoteIdentificado.megas}\n💰 Referência: ${mem.referencia}`;

            await enviarMensagemTexto(sender, `${msgManual}\n\n${usuarioTag}`, { mentions: [participante] });
            return;
        }

        await inserirNaFilaAtiva({
            telefone: numeroLimpoText,
            pacote: pacoteIdentificado.megas,
            status: 'pendente',
            sender: participante,
            referencia: mem.referencia,
            grupo_id: sender
        });

        const msg = `✅ *Pedido Recebido!*\n\n💰 *Referência:* ${mem.referencia}\n📊 *Megas:* ${pacoteIdentificado.megas}\n📱 *Número:* ${numeroLimpoText}\n\n_⏳Processando... Aguarde enquanto o Sistema executa a transferência_`;
        await sendMention(msg);
        return;
    }

    // Comandos por palavra-chave e comandos customizados (por grupo_id)
    const cmd = text.toLowerCase().trim();

    const palavrasTabela = ['tabela', 'preço', 'precos', 'preco', 'valores', 'valor', 'quanto custa', 'pacotes'];
    if (palavrasTabela.some(p => cmd.includes(p))) {
        const resTabela = await pool.query(
            `SELECT resposta FROM comandos_customizados WHERE comando = 'tabela' AND grupo_id = $1 LIMIT 1`,
            [sender]
        );
        if (resTabela.rows[0]?.resposta) {
            await sendMention(resTabela.rows[0].resposta);
            return;
        }
    }

    const palavrasPagamento = ['pagamento', 'pagar', 'como pagar', 'm-pesa', 'mpesa', 'e-mola', 'emola', 'conta'];
    if (palavrasPagamento.some(p => cmd.includes(p))) {
        const resPagamento = await pool.query(
            `SELECT resposta FROM comandos_customizados WHERE comando = 'pagamento' AND grupo_id = $1 LIMIT 1`,
            [sender]
        );
        if (resPagamento.rows[0]?.resposta) {
            await sendMention(resPagamento.rows[0].resposta);
            return;
        }
    }

    const palavrasComo = ['como', 'como comprar', 'como fazer para adquirir', 'adquirir', 'passos'];
    if (palavrasComo.some(p => cmd.includes(p))) {
        const resComo = await pool.query(
            `SELECT resposta FROM comandos_customizados WHERE comando = 'como' AND grupo_id = $1 LIMIT 1`,
            [sender]
        );
        if (resComo.rows[0]?.resposta) {
            await sendMention(resComo.rows[0].resposta);
            return;
        }
    }

    const resGeral = await pool.query(
        `SELECT resposta FROM comandos_customizados WHERE comando = $1 AND grupo_id = $2 LIMIT 1`,
        [cmd, sender]
    );
    if (resGeral.rows[0]?.resposta) {
        await sendMention(resGeral.rows[0].resposta);
        return;
    }
}

// ==========================================
// MONITOR DE CONFIRMAÇÕES PENDENTES
// ==========================================
function iniciarMonitorConfirmacoesPendentes() {
    setInterval(async () => {
        try {
            const { rows: aguardandoLista } = await pool.query(
                `SELECT * FROM memoria_aguardando WHERE status = 'aguardando_confirmacao' ORDER BY id ASC`
            );
            if (!aguardandoLista || aguardandoLista.length === 0) return;

            for (const itemAg of aguardandoLista) {
                if (!itemAg.referencia) continue;

                const { rows: txRows } = await pool.query(
                    `SELECT * FROM transecoes_pendentes
                     WHERE UPPER(TRIM(referencia)) = UPPER(TRIM($1))
                       AND status = 'pendente'
                     ORDER BY id ASC LIMIT 1`,
                    [String(itemAg.referencia).trim()]
                );

                const txPendente = txRows[0];
                if (!txPendente) continue;

                const valorAg = Number(itemAg.valor || 0);
                const valorTx = Number(txPendente.valor || 0);
                if (valorAg > 0 && valorTx > 0 && Math.abs(valorAg - valorTx) > 0.01) {
                    continue;
                }

                const dataHoraAtual = new Date().toLocaleString('pt-PT', { timeZone: 'Africa/Maputo' });
                const clienteJid = itemAg.sender;
                const clienteNum = extrairNumeroLimpo(clienteJid);
                const clienteTag = clienteNum ? `@${clienteNum}` : (itemAg.usado_por || '@Cliente');
                const grupoDestino = itemAg.grupo_id || GRUPO_PERMITIDO_ID;

                const pacoteInfo = await identificarEProcessarPacote(
                    valorTx || valorAg || null,
                    itemAg.pacote && itemAg.pacote !== 'N/A' ? itemAg.pacote : null
                );

                await pool.query(
                    `UPDATE transecoes_pendentes SET status = 'processado' WHERE id = $1`,
                    [txPendente.id]
                );

                await pool.query(
                    `UPDATE memoria_aguardando
                     SET status = 'usado', usado_por = $1, data_uso = $2, pacote = COALESCE($3, pacote)
                     WHERE id = $4`,
                    [clienteTag, dataHoraAtual, pacoteInfo.megas, itemAg.id]
                );

                const telFinal = itemAg.telefone || 'N/A';
                if (!pacoteInfo.encontradoNaTabela) {
                    if (telFinal !== 'N/A' && /^\d{9}$/.test(telFinal)) {
                        await registarCompraCliente(clienteJid, telFinal, 'N/A', itemAg.referencia, grupoDestino);
                    }
                    const avisoForaTabela = `${montarAvisoValorForaTabela(valorTx || valorAg)}\n\n${clienteTag}`;
                    const mencoesFora = clienteJid ? [clienteJid] : [];
                    try {
                        await enviarMensagemTexto(grupoDestino, avisoForaTabela, { mentions: mencoesFora });
                    } catch {
                        await enviarMensagemTexto(grupoDestino, avisoForaTabela);
                    }
                    continue;
                }

                if (telFinal !== 'N/A' && /^\d{9}$/.test(telFinal)) {
                    await inserirNaFilaAtiva({
                        telefone: telFinal,
                        pacote: pacoteInfo.megas,
                        status: 'pendente',
                        sender: clienteJid,
                        referencia: itemAg.referencia,
                        grupo_id: grupoDestino
                    });
                }

                const msgConfirmado =
                    `✅ *Pedido Confirmado!*\n\n` +
                    `💰 *Referência:* ${itemAg.referencia}\n` +
                    `📊 *Megas:* ${pacoteInfo.megas}\n` +
                    `📱 *Número:* ${telFinal}\n` +
                    `👤 *Cliente:* ${clienteTag}\n\n` +
                    `_⏳Processando... Aguarde enquanto o Sistema executa a transferência_`;

                const mencoes = clienteJid ? [clienteJid] : [];
                try {
                    await enviarMensagemTexto(grupoDestino, msgConfirmado, { mentions: mencoes });
                } catch {
                    await enviarMensagemTexto(grupoDestino, msgConfirmado);
                }
            }
        } catch (err) {
            console.log("Erro no monitor de confirmações pendentes:", err);
        }
    }, 4000);
}

// ==========================================
// MONITOR DO MACRODROID DIRETO E INFALÍVEL
// ==========================================
function iniciarMonitorMacrodroid() {
    setInterval(async () => {
        try {
            const resMacro = await pool.query('SELECT * FROM historico_concluidos');
            const concluidosMacro = resMacro.rows;

            if (!concluidosMacro || concluidosMacro.length === 0) return;

            for (const itemMacro of concluidosMacro) {
                let tabelaEncontrada = 'fila_macrodroid';
                if (itemMacro.referencia) {
                    const refLimpa = itemMacro.referencia.trim();
                    for (const tabela of TABELAS_FILA) {
                        const updateRes = await pool.query(
                            `UPDATE ${tabela}
                             SET status = 'concluido'
                             WHERE referencia ILIKE $1
                             RETURNING id`,
                            [`%${refLimpa}%`]
                        );

                        if (updateRes.rows && updateRes.rows.length > 0) {
                            tabelaEncontrada = tabela;
                            break;
                        }
                    }
                }

                const refTransacao = itemMacro.referencia || 'N/A';
                const telTransacao = itemMacro.telefone || 'N/A';
                const pacTransacao = itemMacro.pacote || 'N/A';
                let clienteSender = itemMacro.sender || null;

                if (!clienteSender && refTransacao !== 'N/A') {
                    const resMem = await pool.query(
                        'SELECT sender FROM memoria_aguardando WHERE referencia = $1 LIMIT 1',
                        [refTransacao]
                    );
                    if (resMem.rows[0]) {
                        clienteSender = resMem.rows[0].sender;
                    }
                }

                let grupoJid = itemMacro.grupo_id || GRUPO_PERMITIDO_ID;

                if (!itemMacro.grupo_id && refTransacao !== 'N/A') {
                    for (const tabela of TABELAS_FILA) {
                        const resFila = await pool.query(
                            `SELECT grupo_id FROM ${tabela} WHERE referencia ILIKE $1 LIMIT 1`,
                            [`%${refTransacao}%`]
                        );

                        if (resFila.rows[0]?.grupo_id) {
                            grupoJid = resFila.rows[0].grupo_id;
                            break;
                        }
                    }
                }

                const clienteTag = clienteSender ? `@${extrairNumeroLimpo(clienteSender)}` : '@Cliente';
                const dataHoraAtual = new Date().toLocaleString('pt-PT', { timeZone: 'Africa/Maputo' });
                const nomeDispositivoFinal = formatarNomeDispositivo(tabelaEncontrada);

                const mensagemSucesso =
                    `✅ *Transação Concluída Com Sucesso*\n\n` +
                    `💰 *Referência:* ${refTransacao}\n` +
                    `📱 *Número:* ${telTransacao}\n` +
                    `📦 *Pacote:* ${pacTransacao}\n` +
                    `🕒 *Data/Hora:* ${dataHoraAtual}\n` +
                    `👤 *Cliente:* ${clienteTag}\n` +
                    `📲 *Finalizado:* ${nomeDispositivoFinal}\n\n` +
                    `_Transferencia Processada Automáticamente Pelo Sistema_`;

                const mentionsList = clienteSender ? [clienteSender] : [];

                await enviarMensagemTexto(grupoJid, mensagemSucesso, { mentions: mentionsList });
                console.log(`Transação ${refTransacao} notificada com sucesso no grupo ${grupoJid}!`);

                await pool.query('DELETE FROM historico_concluidos WHERE id = $1', [itemMacro.id]);
            }
        } catch (err) {
            console.log("Erro no monitor do MacroDroid:", err);
        }
    }, 4000);
}

// ==========================================
// SERVIDOR WEB PARA RECEBER WEBHOOK DA EVOLUTION API
// ==========================================
function iniciarServidorWebhook() {
    const server = http.createServer(async (req, res) => {
        if (req.method === 'GET' && (req.url === '/' || req.url === '/health')) {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ status: 'online', service: 'AUTO_BOT', db: 'railway-postgres', provider: 'evolution-api' }));
            return;
        }

        if (req.method === 'POST') {
            let rawBody = '';
            req.on('data', chunk => {
                rawBody += chunk.toString();
            });

            req.on('end', async () => {
                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ received: true }));

                try {
                    if (!rawBody) return;
                    const body = JSON.parse(rawBody);
                    const evento = String(body.event || '').toUpperCase().replace(/\./g, '_');
                    const payload = body.data || body;

                    if (evento === 'MESSAGES_UPSERT') {
                        if (Array.isArray(payload?.messages)) {
                            for (const m of payload.messages) {
                                await processarMensagemRecebida(m);
                            }
                        } else if (payload?.key && payload?.message) {
                            await processarMensagemRecebida(payload);
                        }
                    } else if (evento === 'GROUP_PARTICIPANTS_UPDATE') {
                        await processarAtualizacaoGrupo(payload);
                    }
                } catch (err) {
                    console.log("Erro ao processar webhook da Evolution API:", err);
                }
            });
            return;
        }

        res.writeHead(404);
        res.end();
    });

    server.listen(PORT, '0.0.0.0', () => {
        console.log(`🤖 AUTO_BOT ONLINE NA PORTA ${PORT} (POSTGRES + EVOLUTION API) ✅`);
    });
}

async function startBot() {
    await inicializarBancoDados();
    await carregarConfigFilas();
    iniciarServidorWebhook();
    iniciarMonitorMacrodroid();
    iniciarMonitorConfirmacoesPendentes();
    iniciarMonitorRelatorioDiario();
}

startBot();
