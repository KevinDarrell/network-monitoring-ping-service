const axios = require('axios');
const ping = require('ping');
const os = require('os'); // Import untuk deteksi IP
const { createServer } = require('http');
const { Server } = require('socket.io');

// ------------------------------------------------------------------
// --- FUNGSI DETEKSI IP OTOMATIS (AGAR SELALU BISA DIAKSES DI LAN) ---
// ------------------------------------------------------------------

/**
 * Fungsi untuk menemukan alamat IP lokal PC server saat ini.
 * @returns {string} Alamat IP lokal (misalnya: 192.168.1.5)
 */
function getLocalIpAddress() {
    const interfaces = os.networkInterfaces();
    for (const interfaceName in interfaces) {
        const netInterfaces = interfaces[interfaceName];
        for (const netInterface of netInterfaces) {
            // Abaikan loopback (127.0.0.1) dan pastikan itu IPv4 dan bukan internal
            if (netInterface.family === 'IPv4' && !netInterface.internal) {
                // Biasanya, ini akan mengambil alamat IP LAN/WiFi yang benar
                return netInterface.address;
            }
        }
    }
    // Fallback jika tidak ditemukan IP jaringan yang valid
    console.error("Warning: Local IP address not found. Falling back to localhost.");
    return '127.0.0.1';
}

// Dapatkan IP lokal secara otomatis
const LOCAL_IP = getLocalIpAddress();

// --- Konfigurasi Dinamis & Statis ---
const SPRING_BOOT_PORT = 8080;
const WEBSOCKET_PORT = 3001;

// URL Endpoint Spring Boot (menggunakan IP yang ditemukan secara otomatis)
const API_BASE_URL = `http://${LOCAL_IP}:${SPRING_BOOT_PORT}`;
const SPRING_BOOT_API_URL = `${API_BASE_URL}/api/monitoring/all-targets`;

const PING_INTERVAL_MS = 1000; // 5 detik
const PING_TIMEOUT_SEC = 2; // Library 'ping' menggunakan DETIK
// ------------------------------------


// Buat server HTTP dan Socket.io
const httpServer = createServer();
const io = new Server(httpServer, {
    cors: { origin: "*", methods: ["GET", "POST"] } // Izinkan semua koneksi frontend
});

/**
 * Fungsi pingHost (menggunakan library 'ping')
 */
function pingHost(ip) {
    return new Promise((resolve) => {
        ping.promise.probe(ip, { timeout: PING_TIMEOUT_SEC })
            .then((res) => resolve({ ip: ip, status: res.alive ? 'UP' : 'DOWN' }))
            .catch(() => resolve({ ip: ip, status: 'DOWN' }));
    });
}

/**
 * Fungsi utama: Mengambil data dari API dan melakukan semua ping.
 */
async function fetchAndPing() {
    console.log(`[${new Date().toLocaleTimeString()}] Memulai siklus ping...`);
    let targets = [];

    // 1. Ambil daftar target dari Spring Boot
    try {
        const response = await axios.get(SPRING_BOOT_API_URL);
        targets = response.data;

        // Validasi: Pastikan API mengembalikan 'deviceId' dan 'timbanganName'
        if (targets && targets.length > 0 && targets.some(t => t.deviceType !== 'SAP' && (t.deviceId === undefined || t.timbanganName === undefined))) {
             console.error("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!");
             console.error("ERROR: API Spring Boot TIDAK MENGEMBALIKAN 'deviceId' atau 'timbanganName'.");
             console.error("Pastikan MonitoringTargetDTO.java & MonitoringService.java sudah benar.");
             console.error("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!");
             return;
        }
        if (!targets || targets.length === 0) {
            console.warn("API Spring Boot tidak mengembalikan target. Cek database Spring Boot.");
            return;
        }
    } catch (error) {
        console.error(`ERROR: Gagal mengambil data dari API Spring Boot di ${SPRING_BOOT_API_URL}`);
        console.error("   Pastikan server Spring Boot (port 8080) sudah berjalan dan CORS sudah dikonfigurasi.");
        return;
    }

    // 2. Lakukan semua ping secara bersamaan
    const pingPromises = targets.map(target => pingHost(target.ipAddress));
    const results = await Promise.all(pingPromises);

    // 3. Buat objek status { deviceId: status, ..., 'SAP': status }
    const statusResult = {};
    const sapTarget = targets.find(t => t.deviceType === 'SAP');
    const sapResult = sapTarget ? results.find(r => r.ip === sapTarget.ipAddress) : null;
    statusResult['SAP'] = sapResult ? sapResult.status : 'DOWN';

    const resultsByTimbangan = {}; // Untuk room produksi
    const adminSummary = { // Untuk room admin
        sapStatus: statusResult['SAP'],
        companies: {}
    };

    // 4. Proses semua device (PLC & Barrier Gate)
    for (const target of targets) {
        if (target.deviceType === 'SAP') continue;

        const { companyName, timbanganId, timbanganName, deviceId, ipAddress } = target;
        if (!companyName || !timbanganId || deviceId === undefined || deviceId === null) {
            console.warn(`Data target tidak lengkap (missing data):`, target);
            continue;
        }

        // Cari hasil ping
        const result = results.find(r => r.ip === ipAddress);
        const deviceStatus = result ? result.status : 'DOWN';

        // A. Kelompokkan untuk Room Produksi (per timbanganId)
        if (!resultsByTimbangan[timbanganId]) {
            resultsByTimbangan[timbanganId] = {};
        }
        resultsByTimbangan[timbanganId][deviceId] = deviceStatus;

        // B. Kelompokkan untuk Ringkasan Admin
        if (!adminSummary.companies[companyName]) {
            adminSummary.companies[companyName] = {};
        }
        if (!adminSummary.companies[companyName][timbanganId]) {
            adminSummary.companies[companyName][timbanganId] = {
                timbanganName: timbanganName || `Timbangan ${timbanganId}`, // Ambil nama timbangan
                total: 0,
                up: 0,
                down: 0
            };
        }
        // Hitung status
        adminSummary.companies[companyName][timbanganId].total++;
        if (deviceStatus === 'UP') {
            adminSummary.companies[companyName][timbanganId].up++;
        } else {
            adminSummary.companies[companyName][timbanganId].down++;
        }
    }

    // 5. Kirim hasil ke Room Produksi
    console.log("--- Hasil Ping (by ID) untuk Produksi ---");
    for (const [timbanganId, deviceStatuses] of Object.entries(resultsByTimbangan)) {
        const payload = { ...deviceStatuses, SAP: statusResult['SAP'] };
        const roomName = `timbangan_${timbanganId}`;
        console.log(`Mengirim ke room '${roomName}':`, payload);
        io.to(roomName).emit('monitoring-update', payload);
    }
    console.log("-----------------------------------------");

    // 6. Kirim Ringkasan ke Room Admin
    console.log("Mengirim ringkasan ke admin_overview:", adminSummary);
    io.to('admin_overview').emit('overview-update', adminSummary);
    console.log("--------------------");
}

// Logika koneksi WebSocket
io.on('connection', (socket) => {
    console.log(`[INFO] Client baru terhubung: ${socket.id}`);

    // Listener untuk room Produksi (view.js)
    socket.on('join-room', (timbanganId) => {
        const roomName = `timbangan_${timbanganId}`;
        socket.join(roomName);
        console.log(`[INFO] Client ${socket.id} bergabung ke room: ${roomName}`);
    });

    // Listener untuk room Admin (admin.js)
    socket.on('join-admin-room', () => {
        socket.join('admin_overview');
        console.log(`[INFO] Admin ${socket.id} bergabung ke room: admin_overview`);
    });

    // Listener saat frontend terputus
    socket.on('disconnect', () => {
        console.log(`[INFO] Client terputus: ${socket.id}`);
    });
});

// Jalankan server HTTP
httpServer.listen(WEBSOCKET_PORT, () => {
    console.log(`=======================================================`);
    console.log(`IP Server Monitoring Node.js: ${LOCAL_IP}`);
    console.log(`API Spring Boot Target: ${SPRING_BOOT_API_URL}`);
    console.log(`>>> Service Monitoring Node.js (Fase 2) berjalan di port ${WEBSOCKET_PORT}`);
    console.log(`>>> Siap menerima koneksi WebSocket...`);
    console.log(`=======================================================`);

    // Mulai loop ping
    fetchAndPing(); // Jalankan pertama kali
    setInterval(fetchAndPing, PING_INTERVAL_MS); // Ulangi setiap interval
});