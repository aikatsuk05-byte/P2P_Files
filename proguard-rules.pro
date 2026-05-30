package com.example.data

import android.content.Context
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import java.util.UUID
import kotlin.random.Random

sealed class SyncEvent {
    data class StatusLog(val message: String, val isSpeed: Boolean = false) : SyncEvent()
    data class MetadataSynced(val fileCount: Int, val deviceName: String) : SyncEvent()
    data class TransferProgress(val progress: Float, val speedMBs: Double, val remainingSecs: Double) : SyncEvent()
    object TransferCompleted : SyncEvent()
    object Connected : SyncEvent()
    object Disconnected : SyncEvent()
}

class P2PRepository(private val context: Context) {
    private val db = AppDatabase.getDatabase(context)
    private val fileDao = db.virtualFileDao()
    private val peerDao = db.peerNodeDao()
    private val logDao = db.transferLogDao()

    private val repositoryScope = CoroutineScope(Dispatchers.IO)

    // Flow of logs to display in live terminal/system console
    private val _systemLog = MutableSharedFlow<SyncEvent>(extraBufferCapacity = 50)
    val systemLog: SharedFlow<SyncEvent> = _systemLog.asSharedFlow()

    // Status attributes of P2P network
    private val _connectionSpeed = MutableStateFlow<String>("0 Gbps")
    val connectionSpeed: StateFlow<String> = _connectionSpeed.asStateFlow()

    private val _activePeerName = MutableStateFlow<String?>(null)
    val activePeerName: StateFlow<String?> = _activePeerName.asStateFlow()

    private val _clipboardFile = MutableStateFlow<VirtualFile?>(null)
    val clipboardFile: StateFlow<VirtualFile?> = _clipboardFile.asStateFlow()

    private val _isNegotiating = MutableStateFlow(false)
    val isNegotiating: StateFlow<Boolean> = _isNegotiating.asStateFlow()

    private val _isTransferring = MutableStateFlow(false)
    val isTransferring: StateFlow<Boolean> = _isTransferring.asStateFlow()

    private val _transferProgress = MutableStateFlow(0f)
    val transferProgress: StateFlow<Float> = _transferProgress.asStateFlow()

    private val _transferSpeed = MutableStateFlow(0.0) // in MB/s
    val transferSpeed: StateFlow<Double> = _transferSpeed.asStateFlow()

    val allFiles: Flow<List<VirtualFile>> = fileDao.getAllFiles()
    val localFiles: Flow<List<VirtualFile>> = fileDao.getFilesByPartition("local")
    val peerFiles: Flow<List<VirtualFile>> = fileDao.getFilesByPartition("peer")
    val peerNodes: Flow<List<PeerNode>> = peerDao.getAllPeers()
    val transferLogs: Flow<List<TransferLog>> = logDao.getAllLogs()

    init {
        repositoryScope.launch {
            seedDatabaseIfEmpty()
        }
    }

    private suspend fun seedDatabaseIfEmpty() {
        val count = fileDao.getFilesByPartition("local").first().size
        if (count == 0) {
            // Seed local partition files
            val defaultLocals = listOf(
                VirtualFile(name = "OS_Kernel_v15.sys", sizeInBytes = 48512300, type = "archive", partition = "local", content = "Android build system core system kernel, optimized for real-time virtual paging over Wi-Fi 7 channels.", ownerDeviceName = "My Device"),
                VirtualFile(name = "Home_Grid_Configuration.plist", sizeInBytes = 1240, type = "document", partition = "local", content = "P2P_Files central interface layouts, defining persistent folder trees and peer-mounting configurations.", ownerDeviceName = "My Device"),
                VirtualFile(name = "Startup_Chime_Ambient.wav", sizeInBytes = 3200000, type = "audio", partition = "local", content = "Muffled low-frequency stereo audio playing at bootup, demonstrating peer virtual network mount ready status.", ownerDeviceName = "My Device"),
                VirtualFile(name = "Security_Key_BLE_Handshake.pem", sizeInBytes = 4096, type = "document", partition = "local", content = "Private AES-256 peer discovery session payload. Rotates automatically over low-energy advertisements.", ownerDeviceName = "My Device"),
                VirtualFile(name = "Camera_Burst_01.heic", sizeInBytes = 5400000, type = "image", partition = "local", content = "Ultra widescreen HDR photo of system server components", ownerDeviceName = "My Device")
            )
            for (file in defaultLocals) {
                fileDao.insertFile(file)
            }

            // Seed peer targets ready for BLE discovery
            val initialPeers = listOf(
                PeerNode(id = "AA:BB:CC:DD:01:02", name = "Nexus-Alpha (Pixel 9)", ipAddress = "192.168.49.12", status = "DISCOVERED", signalStrength = 92, isGroupOwner = false),
                PeerNode(id = "11:22:33:44:55:66", name = "Galaxy-S26-Ultra", ipAddress = "192.168.49.25", status = "DISCOVERED", signalStrength = 87, isGroupOwner = true),
                PeerNode(id = "DE:AD:BE:EF:07:07", name = "Horizon-Surface-X", ipAddress = "192.168.49.40", status = "DISCOVERED", signalStrength = 64, isGroupOwner = false)
            )
            for (peer in initialPeers) {
                peerDao.insertPeer(peer)
            }
        }
    }

    // Command: Create a file on a partition
    suspend fun createVirtualFile(name: String, sizeMB: Double, type: String, partition: String, content: String) {
        val sizeInBytes = (sizeMB * 1024 * 1024).toLong()
        val currentDevice = if (partition == "local") "My Device" else (_activePeerName.value ?: "Virtual Device")
        val file = VirtualFile(
            name = name,
            sizeInBytes = sizeInBytes,
            type = type,
            partition = partition,
            content = content,
            ownerDeviceName = currentDevice
        )
        fileDao.insertFile(file)
        triggerMetadataSyncLog("Virtual file '$name' was instantly created in partition '$partition'.")
    }

    // Command: Delete file
    suspend fun deleteFile(id: Int, name: String) {
        fileDao.deleteFileById(id)
        triggerMetadataSyncLog("File '$name' was deleted. Propagated metadata update instantly across nodes via BLE.")
    }

    // Copy to clipboard
    fun copyToClipboard(file: VirtualFile) {
        _clipboardFile.value = file
        repositoryScope.launch {
            _systemLog.emit(SyncEvent.StatusLog("Copied '${file.name}' to Virtual Clipboard. Ready to paste in any partition.", false))
        }
    }

    // Execute Paste containing simulated Wi-Fi Direct Transfer
    fun triggerPaste(targetPartition: String) {
        val file = _clipboardFile.value
        if (file == null) {
            repositoryScope.launch {
                _systemLog.emit(SyncEvent.StatusLog("Clipboard is empty. Copy a file first.", false))
            }
            return
        }

        if (file.partition == targetPartition) {
            repositoryScope.launch {
                _systemLog.emit(SyncEvent.StatusLog("File already resides in '$targetPartition' partition. No transfer needed.", false))
            }
            return
        }

        repositoryScope.launch {
            try {
                _isTransferring.value = true
                val peerName = _activePeerName.value ?: "Galaxy-S26-Ultra"
                _systemLog.emit(SyncEvent.StatusLog("🚀 Initiating high-speed file transfer over P2P Wi-Fi Direct link...", false))
                _systemLog.emit(SyncEvent.StatusLog("Négociation du tunnel de transfert à 160MHz (Wi-Fi 7)...", false))
                delay(800)

                val fileSize = file.sizeInBytes
                val direction = if (targetPartition == "peer") "PUSH" else "PULL"
                
                // Transfer simulation
                val steps = 20
                val totalDurationMs = 1500L + Random.nextLong(1000)
                val stepDelay = totalDurationMs / steps
                
                for (i in 1..steps) {
                    val progress = i.toFloat() / steps
                    _transferProgress.value = progress
                    
                    // Speeds peaking around 850 MB/s to 1200 MB/s (Wi-Fi 7)
                    val currentSpeed = 850.0 + Random.nextDouble(350.0)
                    _transferSpeed.value = currentSpeed
                    
                    val remainingBytes = fileSize * (1.0 - progress)
                    val remainingMB = remainingBytes / (1024.0 * 1024.0)
                    val remainingSecs = remainingMB / currentSpeed

                    _systemLog.emit(SyncEvent.TransferProgress(progress, currentSpeed, remainingSecs))
                    delay(stepDelay)
                }

                _transferProgress.value = 1.0f
                _transferSpeed.value = 0.0

                // Insert copied file into database
                val copiedFile = file.copy(
                    id = 0, // auto gen
                    partition = targetPartition,
                    timestamp = System.currentTimeMillis()
                )
                fileDao.insertFile(copiedFile)

                // Insert Log
                val actualSpeed = 950.0 + Random.nextDouble(150.0)
                val elapsedSecs = totalDurationMs / 1000.0
                val log = TransferLog(
                    fileName = file.name,
                    fileSizeInBytes = fileSize,
                    speedMegaBytesPerSecond = actualSpeed,
                    durationMs = totalDurationMs,
                    direction = direction,
                    peerName = peerName
                )
                logDao.insertLog(log)

                _systemLog.emit(SyncEvent.StatusLog("✅ Copie terminée avec succès!", false))
                _systemLog.emit(SyncEvent.StatusLog("Fichier '${file.name}' synchronisé dans la partition '${targetPartition}'.", false))
                _systemLog.emit(SyncEvent.TransferCompleted)

                _clipboardFile.value = null // clear clipboard
            } catch (e: Exception) {
                _systemLog.emit(SyncEvent.StatusLog("❌ Echec du transfert: ${e.message}", false))
            } finally {
                _isTransferring.value = false
            }
        }
    }

    // Trigger Connection/Negotiation between simulated Peer Node
    fun initiateP2PNegotiation(peer: PeerNode) {
        if (_isNegotiating.value) return

        repositoryScope.launch {
            try {
                _isNegotiating.value = true
                peerDao.insertPeer(peer.copy(status = "NEGOTIATING"))
                
                _systemLog.emit(SyncEvent.StatusLog("🔄 Lancement de la découverte BLE pour l'échange de clés de cryptage...", false))
                delay(1000)
                _systemLog.emit(SyncEvent.StatusLog("🔑 Paire de clés partagées négociées via BLE avec '${peer.name}'.", false))
                delay(600)
                
                _systemLog.emit(SyncEvent.StatusLog("📡 Négociation du Wi-Fi Direct (P2P)...", false))
                _systemLog.emit(SyncEvent.StatusLog("Création du réseau local direct : SSID=DIRECT-P2P_Files_${Random.nextInt(100, 999)}", false))
                delay(1200)

                val isLocalGroupOwner = Random.nextBoolean()
                val role = if (isLocalGroupOwner) "Group Owner (Master)" else "Client"
                _systemLog.emit(SyncEvent.StatusLog("Determining Group Owner role... Assigned as: $role", false))
                delay(800)

                _systemLog.emit(SyncEvent.StatusLog("⚡ Connexion Wi-Fi Direct établie ! Allocation IP : Subnet 192.168.49.x", false))
                _systemLog.emit(SyncEvent.StatusLog("Calibrating link capacity... Super High Throughput detected (Wi-Fi 7 - 160MHz)", false))
                _connectionSpeed.value = "1.2 Gbps"
                _activePeerName.value = peer.name
                
                // Update Peer entity to CONNECTED
                peerDao.insertPeer(peer.copy(
                    status = "CONNECTED",
                    isGroupOwner = isLocalGroupOwner,
                    lastSeen = System.currentTimeMillis()
                ))

                // Sync remote partition files
                syncPeerFilesFromDiscovery(peer.name)

                _systemLog.emit(SyncEvent.Connected)
                _systemLog.emit(SyncEvent.StatusLog("🟢 Partition Réseau '${peer.name}' montée avec succès ! Les fichiers distants sont maintenant traités comme locaux.", false))
            } catch (e: Exception) {
                _systemLog.emit(SyncEvent.StatusLog("❌ Échec de la négociation de liaison : ${e.message}", false))
            } finally {
                _isNegotiating.value = false
            }
        }
    }

    // Disconnect Action
    fun disconnectP2PLink(peer: PeerNode) {
        repositoryScope.launch {
            _connectionSpeed.value = "0 Gbps"
            _activePeerName.value = null
            
            // Set peer status to DISCONNECTED
            peerDao.insertPeer(peer.copy(status = "DISCONNECTED"))
            
            // Clear peer partition
            fileDao.clearPartition("peer")
            
            _systemLog.emit(SyncEvent.Disconnected)
            _systemLog.emit(SyncEvent.StatusLog("🔴 Partition Réseau déconnectée. Stockage virtuel démonté de '${peer.name}'.", false))
        }
    }

    // Scan for new Peers (BLE Simulation)
    fun triggerBLEScanning() {
        repositoryScope.launch {
            _systemLog.emit(SyncEvent.StatusLog("🔍 Balayage BLE Low Energy activé. Recherche d'autres partitions de stockage P2P...", false))
            delay(1500)
            
            // Randomly insert a new peer if not already present
            val names = listOf("OnePlus_12_Home", "iPad_Pro_M4_Storage", "ThinkPad_Liaison", "Ubuntu_Virtual_Drive")
            val selectedName = names[Random.nextInt(names.size)]
            val sampleId = "00:11:22:AA:BB:" + String.format("%02X", Random.nextInt(255))
            
            val newPeer = PeerNode(
                id = sampleId,
                name = selectedName,
                ipAddress = "192.168.49." + Random.nextInt(2, 254),
                status = "DISCOVERED",
                signalStrength = Random.nextInt(60, 98),
                isGroupOwner = false,
                lastSeen = System.currentTimeMillis()
            )
            peerDao.insertPeer(newPeer)
            _systemLog.emit(SyncEvent.StatusLog("✨ Appareils discovered via BLE beacons : '${selectedName}' ($sampleId)", false))
        }
    }

    private suspend fun syncPeerFilesFromDiscovery(peerName: String) {
        fileDao.clearPartition("peer")
        
        // Load default files representing peer's mounted contents
        val peerFilesList = listOf(
            VirtualFile(name = "Camera_Video_HDR.mp4", sizeInBytes = 245000000, type = "video", partition = "peer", content = "Captured beautiful sunset with high dynamics. Extends local disk space seamlessly.", ownerDeviceName = peerName),
            VirtualFile(name = "Confidential_Specs_Draft.docx", sizeInBytes = 450000, type = "document", partition = "peer", content = "Draft layouts detailing direct Wi-Fi 7 channel bundling specifications and low latency scheduling.", ownerDeviceName = peerName),
            VirtualFile(name = "Render_Preview_3D.zip", sizeInBytes = 85200000, type = "archive", partition = "peer", content = "Compressed high polygonal Blender geometry assets", ownerDeviceName = peerName),
            VirtualFile(name = "System_Log_Dumps.log", sizeInBytes = 86000, type = "document", partition = "peer", content = "Decoded socket events. Captures zero packet drops during extreme 1.2Gbps file streams.", ownerDeviceName = peerName),
            VirtualFile(name = "Ambient_Soundtrack_Loop.flac", sizeInBytes = 28000000, type = "audio", partition = "peer", content = "Lossless stereo 192kHz audio recordings for tests", ownerDeviceName = peerName)
        )
        for (f in peerFilesList) {
            fileDao.insertFile(f)
        }
        
        _systemLog.emit(SyncEvent.MetadataSynced(peerFilesList.size, peerName))
    }

    private fun triggerMetadataSyncLog(description: String) {
        repositoryScope.launch {
            _systemLog.emit(SyncEvent.StatusLog("🔄 [BLE MD SYNC] Synchronisation en temps réel de la table d'allocation virtuelle.", false))
            _systemLog.emit(SyncEvent.StatusLog(description, false))
        }
    }

    suspend fun clearAllTransferLogs() {
        logDao.clearLogs()
    }
}
