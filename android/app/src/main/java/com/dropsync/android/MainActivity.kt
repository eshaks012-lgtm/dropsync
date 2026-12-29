package com.dropsync.android

import android.Manifest
import android.app.Activity
import android.content.Intent
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.widget.Button
import android.widget.EditText
import android.widget.LinearLayout
import android.widget.ScrollView
import android.widget.TextView
import android.widget.Toast

class MainActivity : Activity() {
    private lateinit var remoteUrl: EditText
    private lateinit var token: EditText
    private lateinit var port: EditText
    private lateinit var policy: EditText
    private lateinit var status: TextView
    private var destinationTree: Uri? = null

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        requestNotificationPermission()
        destinationTree = getPreferences(MODE_PRIVATE).getString(PREF_DESTINATION_TREE, null)
            ?.let(Uri::parse)
        buildUi()
    }

    override fun onActivityResult(requestCode: Int, resultCode: Int, data: Intent?) {
        super.onActivityResult(requestCode, resultCode, data)
        if (resultCode != RESULT_OK) return
        val uri = data?.data ?: return
        val flags = data.flags and (Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION)
        try {
            contentResolver.takePersistableUriPermission(uri, flags)
        } catch (_: SecurityException) {
            showStatus("The SAF provider did not allow persistent access; keep this app open.")
        }
        when (requestCode) {
            REQUEST_DESTINATION -> {
                destinationTree = uri
                getPreferences(MODE_PRIVATE).edit()
                    .putString(PREF_DESTINATION_TREE, uri.toString())
                    .apply()
                showStatus("Android receive folder selected.")
            }
            REQUEST_SEND_FILE -> startSend(uri, isTree = false)
            REQUEST_SEND_FOLDER -> startSend(uri, isTree = true)
        }
    }

    private fun buildUi() {
        val content = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(dp(20), dp(24), dp(20), dp(24))
        }
        content.addView(TextView(this).apply {
            text = "DropSync Android"
            textSize = 24f
        })
        content.addView(TextView(this).apply {
            text = "Choose a SAF folder for incoming transfers. For sending, choose a file or folder and enter the Windows receiver URL."
            textSize = 14f
        })

        remoteUrl = editField("Windows receiver URL", "http://192.168.1.10:5242")
        token = editField("Shared bearer token", "")
        port = editField("Android receive port", TransferService.DEFAULT_PORT.toString())
        policy = editField("Conflict policy: fail, overwrite, rename, skip", "rename")
        content.addView(remoteUrl)
        content.addView(token)
        content.addView(port)
        content.addView(policy)

        status = TextView(this).apply {
            text = "HTTP is not encrypted; use a trusted network or USB forwarding."
            textSize = 14f
            setPadding(0, dp(12), 0, dp(12))
        }
        content.addView(status)
        content.addView(button("Choose Android receive folder") {
            launchTreePicker(REQUEST_DESTINATION)
        })
        content.addView(button("Start Android receiver") { startReceiver() })
        content.addView(button("Stop Android receiver") {
            TransferService.start(
                this,
                Intent(this, TransferService::class.java).setAction(TransferService.ACTION_STOP_RECEIVER),
            )
        })
        content.addView(button("Send a file") { launchFilePicker() })
        content.addView(button("Send a folder") { launchTreePicker(REQUEST_SEND_FOLDER) })

        setContentView(ScrollView(this).apply { addView(content) })
    }

    private fun startReceiver() {
        val selectedTree = destinationTree
        val secret = token.text.toString()
        val portValue = port.text.toString().toIntOrNull()
        if (selectedTree == null) {
            showStatus("Choose an Android receive folder first.")
            return
        }
        if (secret.isBlank()) {
            showStatus("Enter a shared bearer token.")
            return
        }
        if (portValue == null || portValue !in 1..65535) {
            showStatus("Enter a valid port from 1 to 65535.")
            return
        }
        TransferService.start(
            this,
            Intent(this, TransferService::class.java)
                .setAction(TransferService.ACTION_START_RECEIVER)
                .putExtra(TransferService.EXTRA_TOKEN, secret)
                .putExtra(TransferService.EXTRA_TREE_URI, selectedTree.toString())
                .putExtra(TransferService.EXTRA_PORT, portValue),
        )
        showStatus("Android receiver starting on port $portValue.")
    }

    private fun startSend(uri: Uri, isTree: Boolean) {
        val remote = remoteUrl.text.toString().trim()
        val secret = token.text.toString()
        if (remote.isBlank() || secret.isBlank()) {
            showStatus("Enter the receiver URL and shared bearer token.")
            return
        }
        val selectedPolicy = policy.text.toString().trim().lowercase()
        if (selectedPolicy !in setOf("fail", "overwrite", "rename", "skip")) {
            showStatus("Conflict policy must be fail, overwrite, rename, or skip.")
            return
        }
        TransferService.start(
            this,
            Intent(this, TransferService::class.java)
                .setAction(TransferService.ACTION_SEND)
                .putExtra(TransferService.EXTRA_SOURCE_URI, uri.toString())
                .putExtra(TransferService.EXTRA_REMOTE_URL, remote)
                .putExtra(TransferService.EXTRA_TOKEN, secret)
                .putExtra(TransferService.EXTRA_POLICY, selectedPolicy)
                .putExtra(TransferService.EXTRA_IS_TREE, isTree),
        )
        showStatus("Sending ${if (isTree) "folder" else "file"} in the foreground.")
    }

    private fun launchFilePicker() {
        val intent = Intent(Intent.ACTION_OPEN_DOCUMENT).apply {
            addCategory(Intent.CATEGORY_OPENABLE)
            type = "*/*"
            addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_PERSISTABLE_URI_PERMISSION)
        }
        startActivityForResult(intent, REQUEST_SEND_FILE)
    }

    private fun launchTreePicker(requestCode: Int) {
        val intent = Intent(Intent.ACTION_OPEN_DOCUMENT_TREE).apply {
            addFlags(
                Intent.FLAG_GRANT_READ_URI_PERMISSION or
                    Intent.FLAG_GRANT_WRITE_URI_PERMISSION or
                    Intent.FLAG_GRANT_PERSISTABLE_URI_PERMISSION,
            )
        }
        startActivityForResult(intent, requestCode)
    }

    private fun requestNotificationPermission() {
        if (Build.VERSION.SDK_INT >= 33 &&
            checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS), REQUEST_NOTIFICATIONS)
        }
    }

    private fun editField(label: String, initial: String): EditText =
        EditText(this).apply {
            hint = label
            setText(initial)
            textSize = 16f
        }

    private fun button(label: String, action: () -> Unit): Button =
        Button(this).apply {
            text = label
            setOnClickListener { action() }
        }

    private fun showStatus(message: String) {
        if (::status.isInitialized) status.text = message
        Toast.makeText(this, message, Toast.LENGTH_LONG).show()
    }

    private fun dp(value: Int): Int = (value * resources.displayMetrics.density).toInt()

    companion object {
        private const val PREF_DESTINATION_TREE = "destination_tree"
        private const val REQUEST_DESTINATION = 100
        private const val REQUEST_SEND_FILE = 101
        private const val REQUEST_SEND_FOLDER = 102
        private const val REQUEST_NOTIFICATIONS = 103
    }
}
