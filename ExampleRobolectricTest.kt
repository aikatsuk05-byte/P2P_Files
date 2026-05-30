package com.example.data

import androidx.room.Entity
import androidx.room.PrimaryKey

@Entity(tableName = "peer_nodes")
data class PeerNode(
    @PrimaryKey val id: String, // e.g., mac address or static ID
    val name: String,
    val ipAddress: String,
    val status: String, // "DISCOVERED", "NEGOTIATING", "CONNECTED", "DISCONNECTED"
    val signalStrength: Int, // 0 to 100
    val isGroupOwner: Boolean,
    val lastSeen: Long = System.currentTimeMillis()
)
