package com.example.ui

import android.app.Application
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.viewModelScope
import com.example.data.P2PRepository
import com.example.data.PeerNode
import com.example.data.SyncEvent
import com.example.data.VirtualFile
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch

data class ConsoleMessage(
    val id: String = java.util.UUID.randomUUID().toString(),
    val text: String,
    val type: String, // "system", "speed", "success", "error", "sync"
    val timestamp: Long = System.currentTimeMillis()
)

class P2PViewModel(application: Application) : AndroidViewModel(application) {
    private val repository = P2PRepository(application)

    // Flow listings from ROOM
    val localFiles: StateFlow<List<VirtualFile>> = repository.localFiles.stateIn(
        scope = viewModelScope,
        started = SharingStarted.WhileSubscribed(5000),
        initialValue = emptyList()
    )

    val peerFiles: StateFlow<List<VirtualFile>> = repository.peerFiles.stateIn(
        scope = viewModelScope,
        started = SharingStarted.WhileSubscribed(5000),
        initialValue = emptyList()
    )

    val peerNodes: StateFlow<List<PeerNode>> = repository.peerNodes.stateIn(
        scope = viewModelScope,
        started = SharingStarted.WhileSubscribed(5000),
        initialValue = emptyList()
    )

    val transferLogs = repository.transferLogs.stateIn(
        scope = viewModelScope,
        started = SharingStarted.WhileSubscribed(5000),
        initialValue = emptyList()
    )

    // Combined Unified Virtual Storage State (Local + Peer if connected)
    val unifiedStorage: StateFlow<List<VirtualFile>> = repository.allFiles.stateIn(
        scope = viewModelScope,
        started = SharingStarted.WhileSubscribed(5000),
        initialValue = emptyList()
    )

    // System States
    val connectionSpeed = repository.connectionSpeed
    val activePeerName = repository.activePeerName
    val clipboardFile = repository.clipboardFile
    val isNegotiating = repository.isNegotiating
    val isTransferring = repository.isTransferring
    val transferProgress = repository.transferProgress
    val transferSpeed = repository.transferSpeed

    // Console Logs
    private val _consoleMessages = MutableStateFlow<List<ConsoleMessage>>(
        listOf(
            ConsoleMessage(text = "[BOOT] Initialisation du noyau système P2P_Files V4.1...", type = "system"),
            ConsoleMessage(text = "[BLE_ENG] Mode de balayage BLE d'arrière-plan configuré. En attente...", type = "sync"),
            ConsoleMessage(text = "[FS_DRV] Chiffrement de partition virtuelle configuré.", type = "system")
        )
    )
    val consoleMessages: StateFlow<List<ConsoleMessage>> = _consoleMessages.asStateFlow()

    init {
        // Collect repository stream events and map to console outputs
        viewModelScope.launch {
            repository.systemLog.collect { event ->
                val currentList = _consoleMessages.value.toMutableList()
                when (event) {
                    is SyncEvent.StatusLog -> {
                        val type = when {
                            event.message.startsWith("✅") || event.message.contains("succès") -> "success"
                            event.message.startsWith("❌") -> "error"
                            event.message.startsWith("🔄") || event.message.contains("[BLE") -> "sync"
                            else -> "system"
                        }
                        currentList.add(ConsoleMessage(text = event.message, type = type))
                    }
                    is SyncEvent.MetadataSynced -> {
                        currentList.add(ConsoleMessage(
                            text = "[SYNC] Synchronisation de ${event.fileCount} fichiers de '${event.deviceName}'. Montage de la partition /net/${event.deviceName.replace(" ", "_")}.",
                            type = "sync"
                        ))
                    }
                    is SyncEvent.TransferProgress -> {
                        // We can replace the last speed message or add compact progress indicators.
                        // Let's print progress log selectively to avoid overflowing.
                        if (Random().nextFloat() < 0.25f || event.progress >= 0.99f) {
                            currentList.add(ConsoleMessage(
                                text = "🚀 Copie de fichiers : ${(event.progress * 100).toInt()}% | Débit : ${String.format("%.1f", event.speedMBs)} Mo/s (restant : ${String.format("%.1f", event.remainingSecs)}s)",
                                type = "speed"
                            ))
                        }
                    }
                    is SyncEvent.Connected -> {
                        currentList.add(ConsoleMessage(text = "[SYS_LINK] Tunnel unifié Wi-Fi Direct établi avec succès.", type = "success"))
                    }
                    is SyncEvent.Disconnected -> {
                        currentList.add(ConsoleMessage(text = "[SYS_LINK] Tunnel de communication fermé. Partition réseau démontée.", type = "error"))
                    }
                    else -> {}
                }
                // Keep only last 100 log items
                _consoleMessages.value = if (currentList.size > 100) currentList.takeLast(100) else currentList
            }
        }
    }

    fun triggerScan() {
        viewModelScope.launch {
            repository.triggerBLEScanning()
        }
    }

    fun initiateConnection(peer: PeerNode) {
        viewModelScope.launch {
            repository.initiateP2PNegotiation(peer)
        }
    }

    fun disconnectPeer(peer: PeerNode) {
        viewModelScope.launch {
            repository.disconnectP2PLink(peer)
        }
    }

    fun copyFile(file: VirtualFile) {
        repository.copyToClipboard(file)
    }

    fun pasteClipboard(targetPartition: String) {
        repository.triggerPaste(targetPartition)
    }

    fun createVirtualFile(name: String, sizeMB: Double, type: String, partition: String, content: String) {
        viewModelScope.launch {
            repository.createVirtualFile(name, sizeMB, type, partition, content)
        }
    }

    fun deleteFile(id: Int, name: String) {
        viewModelScope.launch {
            repository.deleteFile(id, name)
        }
    }

    fun clearLogHistory() {
        viewModelScope.launch {
            repository.clearAllTransferLogs()
            _consoleMessages.value = listOf(
                ConsoleMessage(text = "[SYSTEM] Historique de la console effacé.", type = "system")
            )
        }
    }
}

// Java-Compatible Helper class for randoms (avoiding kotlin.random in ViewModel context if preferred)
class Random {
    fun nextFloat(): Float = kotlin.random.Random.nextFloat()
}
