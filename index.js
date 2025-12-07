const axios = require('axios');
const ping = require('ping');
const os = require('os');
const { createServer } = require('http');
const { Server } = require('socket.io');

/**
@returns {string}
 */
function getLocalIpAddress() {
    const interfaces = os.networkInterfaces();
    for (const interfaceName in interfaces) {
        const netInterfaces = interfaces[interfaceName];
        for (const netInterface of netInterfaces) {
        
            if (netInterface.family === 'IPv4' && !netInterface.internal) {
                
                return netInterface.address;
            }
        }
    }
    console.error("Warning: Local IP address not found. Falling back to localhost.");
    return '127.0.0.1';
}

const LOCAL_IP = getLocalIpAddress();

const SPRING_BOOT_PORT = 8080;
const WEBSOCKET_PORT = 3001;

const API_BASE_URL = `http://${LOCAL_IP}:${SPRING_BOOT_PORT}`;
const SPRING_BOOT_API_URL = `${API_BASE_URL}/api/monitoring/all-targets`;

const PING_INTERVAL_MS = 1000; 
const PING_TIMEOUT_SEC = 2; 


const httpServer = createServer();
const io = new Server(httpServer, {
    cors: { origin: "*", methods: ["GET", "POST"] } 
});


function pingHost(ip) {
    return new Promise((resolve) => {
        ping.promise.probe(ip, { timeout: PING_TIMEOUT_SEC })
            .then((res) => resolve({ ip: ip, status: res.alive ? 'UP' : 'DOWN' }))
            .catch(() => resolve({ ip: ip, status: 'DOWN' }));
    });
}


async function fetchAndPing() {
    console.log(`[${new Date().toLocaleTimeString()}] Memulai siklus ping...`);
    let targets = [];

    try {
        const response = await axios.get(SPRING_BOOT_API_URL);
        targets = response.data;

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


    const pingPromises = targets.map(target => pingHost(target.ipAddress));
    const results = await Promise.all(pingPromises);


    const statusResult = {};
    const sapTarget = targets.find(t => t.deviceType === 'SAP');
    const sapResult = sapTarget ? results.find(r => r.ip === sapTarget.ipAddress) : null;
    statusResult['SAP'] = sapResult ? sapResult.status : 'DOWN';

    const resultsByTimbangan = {}; 
    const adminSummary = { 
        sapStatus: statusResult['SAP'],
        companies: {}
    };

    
    for (const target of targets) {
        if (target.deviceType === 'SAP') continue;

        const { companyName, timbanganId, timbanganName, deviceId, ipAddress } = target;
        if (!companyName || !timbanganId || deviceId === undefined || deviceId === null) {
            console.warn(`Data target tidak lengkap (missing data):`, target);
            continue;
        }

    
        const result = results.find(r => r.ip === ipAddress);
        const deviceStatus = result ? result.status : 'DOWN';

        
        if (!resultsByTimbangan[timbanganId]) {
            resultsByTimbangan[timbanganId] = {};
        }
        resultsByTimbangan[timbanganId][deviceId] = deviceStatus;

        
        if (!adminSummary.companies[companyName]) {
            adminSummary.companies[companyName] = {};
        }
        if (!adminSummary.companies[companyName][timbanganId]) {
            adminSummary.companies[companyName][timbanganId] = {
                timbanganName: timbanganName || `Timbangan ${timbanganId}`, 
                total: 0,
                up: 0,
                down: 0
            };
        }
        
        adminSummary.companies[companyName][timbanganId].total++;
        if (deviceStatus === 'UP') {
            adminSummary.companies[companyName][timbanganId].up++;
        } else {
            adminSummary.companies[companyName][timbanganId].down++;
        }
    }


    console.log("--- Hasil Ping (by ID) untuk Produksi ---");
    for (const [timbanganId, deviceStatuses] of Object.entries(resultsByTimbangan)) {
        const payload = { ...deviceStatuses, SAP: statusResult['SAP'] };
        const roomName = `timbangan_${timbanganId}`;
        console.log(`Mengirim ke room '${roomName}':`, payload);
        io.to(roomName).emit('monitoring-update', payload);
    }
    console.log("-----------------------------------------");

    console.log("Mengirim ringkasan ke admin_overview:", adminSummary);
    io.to('admin_overview').emit('overview-update', adminSummary);
    console.log("--------------------");
}


io.on('connection', (socket) => {
    console.log(`[INFO] Client baru terhubung: ${socket.id}`);

    
    socket.on('join-room', (timbanganId) => {
        const roomName = `timbangan_${timbanganId}`;
        socket.join(roomName);
        console.log(`[INFO] Client ${socket.id} bergabung ke room: ${roomName}`);
    });


    socket.on('join-admin-room', () => {
        socket.join('admin_overview');
        console.log(`[INFO] Admin ${socket.id} bergabung ke room: admin_overview`);
    });

    
    socket.on('disconnect', () => {
        console.log(`[INFO] Client terputus: ${socket.id}`);
    });
});


httpServer.listen(WEBSOCKET_PORT, () => {
    console.log(`=======================================================`);
    console.log(`IP Server Monitoring Node.js: ${LOCAL_IP}`);
    console.log(`API Spring Boot Target: ${SPRING_BOOT_API_URL}`);
    console.log(`>>> Service Monitoring Node.js (Fase 2) berjalan di port ${WEBSOCKET_PORT}`);
    console.log(`>>> Siap menerima koneksi WebSocket...`);
    console.log(`=======================================================`);

    
    fetchAndPing(); 
    setInterval(fetchAndPing, PING_INTERVAL_MS); 
});