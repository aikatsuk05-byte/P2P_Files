package com.example.data

import androidx.room.Entity
import androidx.room.PrimaryKey

@Entity(tableName = "transfer_logs")
data class TransferLog(
    @PrimaryKey(autoGenerate = true) val id: Int = 0,
    val fileName: String,
    val fileSizeInBytes: Long,
    val speedMegaBytesPerSecond: Double,
    val durationMs: Long,
    val direction: String, // "PUSH" or "PULL"
    val peerName: String,
    val timestamp: Long = System.currentTimeMillis()
) {
    val formattedSpeed: String
        get() = String.format("%.1f MB/s", speedMegaBytesPerSecond)
}
