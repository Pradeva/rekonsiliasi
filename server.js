const express = require('express');
const sqlite3 = require('sqlite3').verbose();
const EventEmitter = require('events');
const { v4: uuidv4 } = require('uuid');
const path = require('path');

// ==========================================
// 1. INITIALIZATION & SETUP
// ==========================================
const app = express();
const PORT = 3000;

// Middleware
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// Database Setup (SQLite)
const db = new sqlite3.Database('./recon.db', (err) => {
    if (err) console.error('Database connection error:', err.message);
    else console.log('Connected to the SQLite database (recon.db).');
});

// Cache in-memory rules for fast regex parsing
const rulesCache = {};

db.serialize(() => {
    // Create Tables
    db.run(`CREATE TABLE IF NOT EXISTS matching_rules (
        rule_code TEXT PRIMARY KEY,
        trigger_keyword TEXT,
        nar1_regex TEXT,
        sgnr1_regex TEXT
    )`);

    db.run(`CREATE TABLE IF NOT EXISTS recon_summary (
        recon_id TEXT PRIMARY KEY,
        bill_no TEXT,
        total_amount REAL,
        status TEXT,
        reason TEXT,
        time DATETIME DEFAULT CURRENT_TIMESTAMP
    )`);

    db.run(`CREATE TABLE IF NOT EXISTS recon_evidence (
        evidence_id TEXT PRIMARY KEY,
        recon_id TEXT,
        system_source TEXT,
        raw_data_json TEXT,
        FOREIGN KEY(recon_id) REFERENCES recon_summary(recon_id)
    )`);

    // Seed Rule Data & Load to Memory
    const seedRule = {
        rule_code: 'RINTIS_RINBUY',
        trigger_keyword: 'RINBUY',
        nar1_regex: '\\s([0-9]{10})\\s',
        sgnr1_regex: '\\s([0-9]{10})\\s'
    };

    db.get(`SELECT COUNT(*) as count FROM matching_rules`, (err, row) => {
        if (row && row.count === 0) {
            db.run(`INSERT INTO matching_rules (rule_code, trigger_keyword, nar1_regex, sgnr1_regex) VALUES (?, ?, ?, ?)`,
                [seedRule.rule_code, seedRule.trigger_keyword, seedRule.nar1_regex, seedRule.sgnr1_regex],
                () => console.log('Seeded initial matching rule.')
            );
        }
        
        // Load to local memory for fast parsing
        db.all(`SELECT * FROM matching_rules`, (err, rows) => {
            if (rows) {
                rows.forEach(r => rulesCache[r.rule_code] = r);
                console.log('Loaded Rules to Local Memory:', Object.keys(rulesCache));
            }
        });
    });
});

// ==========================================
// 2. STATE STORE SIMULATION (Redis Alternative)
// ==========================================
const pendingCache = new Map();
const TTL_DURATION = 1 * 60 * 1000; // 5 Minutes

function saveToCache(billNo, source, data) {
    if (!pendingCache.has(billNo)) {
        pendingCache.set(billNo, { biller: null, cdc: null, core: null, timer: null });
    }
    
    const state = pendingCache.get(billNo);
    state[source] = data;

    // Reset TTL timer
    if (state.timer) clearTimeout(state.timer);
    
    state.timer = setTimeout(() => {
        console.warn(`[TIMEOUT] BILL_NO ${billNo} dropped due to TTL. Saving to DB as TIMEOUT.`);
        
        // --- LOGIKA BARU: SIMPAN DATA MENGGANTUNG KE DATABASE ---
        const reconId = uuidv4();
        // Ambil nominal dari data mana pun yang tersedia
        const amount = state.biller?.TOTAL_AMOUNT || state.core?.AMOUNT || state.cdc?.SAAMA || 0;
        const reason = `Data tidak lengkap (Biller:${!!state.biller}, CDC:${!!state.cdc}, Core:${!!state.core})`;

        db.serialize(() => {
            db.run(`INSERT INTO recon_summary (recon_id, bill_no, total_amount, status, reason) VALUES (?, ?, ?, ?, ?)`, 
                [reconId, billNo, amount, 'TIMEOUT', reason]);

            const stmt = db.prepare(`INSERT INTO recon_evidence (evidence_id, recon_id, system_source, raw_data_json) VALUES (?, ?, ?, ?)`);
            if (state.biller) stmt.run(uuidv4(), reconId, 'BILLER', JSON.stringify(state.biller));
            if (state.cdc) stmt.run(uuidv4(), reconId, 'CDC', JSON.stringify(state.cdc));
            if (state.core) stmt.run(uuidv4(), reconId, 'CORE', JSON.stringify(state.core));
            stmt.finalize();
        });
        // ---------------------------------------------------------

        pendingCache.delete(billNo);
    }, TTL_DURATION);

    console.log(`[CACHE] Saved ${source} data for BILL_NO: ${billNo}`);
}

// ==========================================
// 3. MATCHING ENGINE LOGIC
// ==========================================
function executeMatchingEngine(billNo) {
    const state = pendingCache.get(billNo);
    if (!state) return;

    // Check completeness (3/3)
    if (!state.biller || !state.cdc || !state.core) {
        console.log(`[WAITING] BILL_NO: ${billNo} is incomplete. (Biller:${!!state.biller}, CDC:${!!state.cdc}, Core:${!!state.core})`);
        return;
    }

    console.log(`[TRIGGER] All 3 data present for BILL_NO: ${billNo}. Running Matching Engine...`);
    
    const { biller, cdc, core } = state;
    const reconId = uuidv4();
    let status = 'MATCHED';
    let reason = null;
    let reasonsArr = [];

    // Validation Logic
    const amountsMatch = (Number(biller.TOTAL_AMOUNT) === Number(core.AMOUNT)) && (Number(core.AMOUNT) === Number(cdc.SAAMA));
    if (!amountsMatch) reasonsArr.push("Amounts differ");

    const accountsMatch = (String(biller.SOURCE_ACCOUNT) === String(core.ACC_DBT));
    if (!accountsMatch) reasonsArr.push("Account numbers differ");

    // Reference matching logic (Core Ref might be a subset of CDC Ref or exact match with Biller)
    const refMatch = String(cdc.SADRF).includes(String(core.REFF_NO).slice(-6)) || (String(biller.REF_NO) === String(core.REFF_NO));
    if (!refMatch) reasonsArr.push("Reference numbers differ");

    if (reasonsArr.length > 0) {
        status = 'DISPUTE';
        reason = reasonsArr.join(' | ');
    }

    // Database Insertion (Transaction simulation)
    db.serialize(() => {
        db.run(`INSERT INTO recon_summary (recon_id, bill_no, total_amount, status, reason) VALUES (?, ?, ?, ?, ?)`, 
            [reconId, billNo, biller.TOTAL_AMOUNT, status, reason]);

        const stmt = db.prepare(`INSERT INTO recon_evidence (evidence_id, recon_id, system_source, raw_data_json) VALUES (?, ?, ?, ?)`);
        stmt.run(uuidv4(), reconId, 'BILLER', JSON.stringify(biller));
        stmt.run(uuidv4(), reconId, 'CDC', JSON.stringify(cdc));
        stmt.run(uuidv4(), reconId, 'CORE', JSON.stringify(core));
        stmt.finalize();
    });

    console.log(`[RESULT] Recon finished for ${billNo}: ${status}`);

    // CRITICAL: Memory Cleanup
    clearTimeout(state.timer);
    pendingCache.delete(billNo);
}

// ==========================================
// 4. MESSAGE BROKER SIMULATION (Kafka Alternative)
// ==========================================
const messageBroker = new EventEmitter();

// Consumer 1: Biller
messageBroker.on('biller_consumer', (data) => {
    const billNo = data.BILL_NO;
    if(billNo) {
        saveToCache(billNo, 'biller', data);
        executeMatchingEngine(billNo);
    }
});

// Helper for regex parsing
function extractBillNo(text, regexStr) {
    try {
        const regex = new RegExp(regexStr);
        const match = text.match(regex);
        return match ? match[1] : null;
    } catch (e) { return null; }
}

// Consumer 2: CDC
messageBroker.on('cdc_consumer', (data) => {
    // For POC, assuming we use the seeded rule
    const rule = rulesCache['RINTIS_RINBUY'];
    const billNo = extractBillNo(data.SGNR1, rule.sgnr1_regex) || data.SGNR1.replace(/\D/g, ''); // fallback if regex fails for testing
    
    if(billNo) {
        saveToCache(billNo, 'cdc', data);
        executeMatchingEngine(billNo);
    }
});

// Consumer 3: Core
messageBroker.on('core_consumer', (data) => {
    const rule = rulesCache['RINTIS_RINBUY'];
    const billNo = extractBillNo(data.NAR1, rule.nar1_regex) || data.NAR1.replace(/\D/g, ''); // fallback
    
    if(billNo) {
        saveToCache(billNo, 'core', data);
        executeMatchingEngine(billNo);
    }
});


// ==========================================
// 5. API ENDPOINTS
// ==========================================

app.post('/api/ingest/biller', (req, res) => {
    messageBroker.emit('biller_consumer', req.body);
    res.json({ message: "Biller event ingested" });
});

app.post('/api/ingest/cdc', (req, res) => {
    messageBroker.emit('cdc_consumer', req.body);
    res.json({ message: "CDC event ingested" });
});

app.post('/api/ingest/core', (req, res) => {
    messageBroker.emit('core_consumer', req.body);
    res.json({ message: "Core event ingested" });
});

app.get('/api/monitor/cache', (req, res) => {
    // Convert Map to Object for JSON response
    const cacheView = {};
    for (let [key, value] of pendingCache.entries()) {
        cacheView[key] = {
            biller: !!value.biller,
            cdc: !!value.cdc,
            core: !!value.core,
            expires_in_ms: value.timer ? value.timer._idleTimeout : null 
        };
    }
    res.json(cacheView);
});

app.get('/api/monitor/ledger', (req, res) => {
    // Fetch last 10 rows and attach evidence
    const query = `
        SELECT s.*, 
            (SELECT raw_data_json FROM recon_evidence WHERE recon_id = s.recon_id AND system_source = 'BILLER') as ev_biller,
            (SELECT raw_data_json FROM recon_evidence WHERE recon_id = s.recon_id AND system_source = 'CDC') as ev_cdc,
            (SELECT raw_data_json FROM recon_evidence WHERE recon_id = s.recon_id AND system_source = 'CORE') as ev_core
        FROM recon_summary s
        ORDER BY s.time DESC LIMIT 10
    `;
    
    db.all(query, [], (err, rows) => {
        if (err) return res.status(500).json({ error: err.message });
        res.json(rows);
    });
});

// Start Server
app.listen(PORT, () => {
    console.log(`🚀 POC Reconciliation Backend running at http://localhost:${PORT}`);
    console.log(`- Frontend URL: http://localhost:${PORT}/`);
});