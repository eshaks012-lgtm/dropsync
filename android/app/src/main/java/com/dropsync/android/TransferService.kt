package com.dropsync.android

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.os.IBinder
import android.util.Log
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class TransferService : Service() {
    private val executor = Executors.newFixedThreadPool(2)
    private val receiverRunning = AtomicBoolean(false)
    private val activeTransfers = AtomicInteger(0)
    @Volatile private var receiver: AndroidHttpReceiver? = null
    @Volatile private var lastNotificationUpdate = 0L

    override fun onCreate() {
        super.onCreate()
        createNotificationChannel()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        startForeground(NOTIFICATION_ID, notification("Starting DropSync"))
        when (intent?.action) {
            ACTION_START_RECEIVER -> startReceiver(intent)
            ACTION_STOP_RECEIVER -> stopReceiver()
            ACTION_SEND -> startSender(intent)
            else -> stopWhenIdle()
        }
        return START_NOT_STICKY
    }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onDestroy() {
        receiver?.close()
        executor.shutdownNow()
        super.onDestroy()
    }

    private fun startReceiver(intent: Intent) {
        val token = intent.getStringExtra(EXTRA_TOKEN)?.takeIf(String::isNotBlank)
        val treeUri = intent.getStringExtra(EXTRA_TREE_URI)?.let(Uri::parse)
        val port = intent.getIntExtra(EXTRA_PORT, DEFAULT_PORT)
        if (token == null || treeUri == null || port !in 1..65535) {
            updateNotification("Receiver settings are incomplete")
            stopWhenIdle()
            return
        }
        if (!receiverRunning.compareAndSet(false, true)) {
            updateNotification("Receiver is already running on port ${intent.getIntExtra(EXTRA_PORT, DEFAULT_PORT)}")
            return
        }

        val server = AndroidHttpReceiver(
            applicationContext,
            TransferDatabase.get(applicationContext),
            token,
            treeUri,
            port,
        )
        receiver = server
        executor.execute {
            try {
                updateNotification("Receiving on port $port — trusted networks only")
                server.serve()
            } catch (failure: Exception) {
                Log.e(TAG, "Receiver stopped", failure)
                updateNotification("Receiver stopped: ${failure.message ?: "network error"}")
            } finally {
                receiverRunning.set(false)
                receiver = null
                stopWhenIdle()
            }
        }
    }

    private fun stopReceiver() {
        receiver?.close()
        receiver = null
        receiverRunning.set(false)
        updateNotification("Receiver stopped")
        stopWhenIdle()
    }

    private fun startSender(intent: Intent) {
        val uri = intent.getStringExtra(EXTRA_SOURCE_URI)?.let(Uri::parse)
        val remote = intent.getStringExtra(EXTRA_REMOTE_URL)
        val token = intent.getStringExtra(EXTRA_TOKEN)
        val policy = intent.getStringExtra(EXTRA_POLICY) ?: "fail"
        val isTree = intent.getBooleanExtra(EXTRA_IS_TREE, false)
        if (uri == null || remote.isNullOrBlank() || token.isNullOrBlank()) {
            updateNotification("Sender settings are incomplete")
            stopWhenIdle()
            return
        }

        activeTransfers.incrementAndGet()
        executor.execute {
            try {
                val sender = AndroidTransferSender(
                    applicationContext,
                    TransferDatabase.get(applicationContext),
                ) { message, completed, total ->
                    val detail = if (total > 0) {
                        "$message — ${completed * 100 / total}%"
                    } else {
                        message
                    }
                    updateNotification(detail)
                }
                sender.send(uri, isTree, remote, token, policy)
                updateNotification("Transfer completed")
            } catch (failure: Exception) {
                Log.e(TAG, "Outgoing transfer failed", failure)
                updateNotification("Transfer failed: ${failure.message ?: "unknown error"}")
            } finally {
                activeTransfers.decrementAndGet()
                stopWhenIdle()
            }
        }
    }

    private fun stopWhenIdle() {
        if (!receiverRunning.get() && activeTransfers.get() == 0) {
            stopForeground(STOP_FOREGROUND_REMOVE)
            stopSelf()
        }
    }

    private fun updateNotification(message: String) {
        val now = android.os.SystemClock.elapsedRealtime()
        if (now - lastNotificationUpdate < NOTIFICATION_UPDATE_INTERVAL_MS) return
        lastNotificationUpdate = now
        getSystemService(NotificationManager::class.java).notify(
            NOTIFICATION_ID,
            notification(message),
        )
    }

    private fun notification(message: String): Notification {
        val openApp = PendingIntent.getActivity(
            this,
            0,
            Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            Notification.Builder(this, CHANNEL_ID)
                .setContentTitle("DropSync")
                .setContentText(message)
                .setSmallIcon(android.R.drawable.stat_sys_upload)
                .setContentIntent(openApp)
                .setOngoing(receiverRunning.get() || activeTransfers.get() > 0)
                .build()
        } else {
            @Suppress("DEPRECATION")
            Notification.Builder(this)
                .setContentTitle("DropSync")
                .setContentText(message)
                .setSmallIcon(android.R.drawable.stat_sys_upload)
                .setContentIntent(openApp)
                .setOngoing(receiverRunning.get() || activeTransfers.get() > 0)
                .build()
        }
    }

    private fun createNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val channel = NotificationChannel(
                CHANNEL_ID,
                "DropSync transfers",
                NotificationManager.IMPORTANCE_LOW,
            )
            getSystemService(NotificationManager::class.java).createNotificationChannel(channel)
        }
    }

    companion object {
        const val DEFAULT_PORT = 5242
        private const val TAG = "DropSyncService"
        private const val CHANNEL_ID = "dropsync_transfer"
        private const val NOTIFICATION_ID = 42
        private const val NOTIFICATION_UPDATE_INTERVAL_MS = 400L

        const val ACTION_START_RECEIVER = "com.dropsync.android.START_RECEIVER"
        const val ACTION_STOP_RECEIVER = "com.dropsync.android.STOP_RECEIVER"
        const val ACTION_SEND = "com.dropsync.android.SEND"
        const val EXTRA_TOKEN = "token"
        const val EXTRA_TREE_URI = "tree_uri"
        const val EXTRA_PORT = "port"
        const val EXTRA_SOURCE_URI = "source_uri"
        const val EXTRA_REMOTE_URL = "remote_url"
        const val EXTRA_POLICY = "policy"
        const val EXTRA_IS_TREE = "is_tree"

        fun start(context: Context, intent: Intent) {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                context.startForegroundService(intent.setClass(context, TransferService::class.java))
            } else {
                context.startService(intent.setClass(context, TransferService::class.java))
            }
        }
    }
}
