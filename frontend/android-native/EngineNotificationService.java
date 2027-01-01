package com.orderflowscalper.remote;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Intent;
import android.os.Build;
import android.os.IBinder;
import androidx.core.app.NotificationCompat;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import org.json.JSONObject;

public class EngineNotificationService extends Service {
    public static final String ACTION_START = "com.orderflowscalper.remote.ENGINE_START";
    public static final String ACTION_STOP = "com.orderflowscalper.remote.ENGINE_STOP";
    public static final String ACTION_STOP_LOCAL = "com.orderflowscalper.remote.ENGINE_STOP_LOCAL";
    public static final String EXTRA_API_BASE = "apiBase";
    public static final String EXTRA_TOKEN = "controlToken";
    private static final String CHANNEL_ID = "orderflow_engine";
    private static final int NOTIFICATION_ID = 4401;
    private final java.util.concurrent.ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private String apiBase = "";
    private String token = "";
    private boolean stopping = false;

    @Override public void onCreate() {
        super.onCreate();
        createChannel();
    }

    @Override public int onStartCommand(Intent intent, int flags, int startId) {
        String action = intent == null ? "" : intent.getAction();
        if (ACTION_STOP.equals(action)) {
            scheduler.execute(this::stopRemoteEngine);
            return START_NOT_STICKY;
        }
        if (ACTION_STOP_LOCAL.equals(action)) {
            clearStoredCredentials();
            stopForeground(true);
            stopSelf();
            return START_NOT_STICKY;
        }
        if (intent != null && intent.hasExtra(EXTRA_API_BASE) && intent.hasExtra(EXTRA_TOKEN)) {
            apiBase = intent.getStringExtra(EXTRA_API_BASE);
            token = intent.getStringExtra(EXTRA_TOKEN);
            getSharedPreferences("engine_notification", MODE_PRIVATE).edit()
                .putString(EXTRA_API_BASE, apiBase).putString(EXTRA_TOKEN, token).apply();
        } else {
            apiBase = getSharedPreferences("engine_notification", MODE_PRIVATE).getString(EXTRA_API_BASE, apiBase);
            token = getSharedPreferences("engine_notification", MODE_PRIVATE).getString(EXTRA_TOKEN, token);
        }
        if (apiBase.isEmpty() || token.isEmpty()) {
            stopSelf();
            return START_NOT_STICKY;
        }
        startForeground(NOTIFICATION_ID, notification("Checking backend engine status…", false));
        scheduler.execute(this::pollEngine);
        return START_STICKY;
    }

    private void pollEngine() {
        if (stopping || apiBase.isEmpty() || token.isEmpty()) return;
        try {
            JSONObject status = request("GET", "/api/independent-flow/status");
            boolean running = status.optBoolean("running", false);
            if (!running) {
                clearStoredCredentials();
                stopForeground(true);
                stopSelf();
                return;
            }
            String detail = "Backend engine is running";
            int symbols = status.optInt("watchlist_count", -1);
            if (symbols >= 0) detail += " • " + symbols + " symbols";
            NotificationManager manager = getSystemService(NotificationManager.class);
            if (manager != null) manager.notify(NOTIFICATION_ID, notification(detail, true));
        } catch (Exception error) {
            NotificationManager manager = getSystemService(NotificationManager.class);
            if (manager != null) manager.notify(NOTIFICATION_ID,
                notification("Backend status unavailable — retrying", true));
        }
        if (!stopping) scheduler.schedule(this::pollEngine, 15, java.util.concurrent.TimeUnit.SECONDS);
    }

    private void stopRemoteEngine() {
        if (stopping) return;
        stopping = true;
        NotificationManager manager = getSystemService(NotificationManager.class);
        if (manager != null) manager.notify(NOTIFICATION_ID, notification("Stopping backend engine…", false));
        try {
            request("POST", "/api/independent-flow/stop");
            clearStoredCredentials();
            stopForeground(true);
            stopSelf();
        } catch (Exception error) {
            stopping = false;
            if (manager != null) manager.notify(NOTIFICATION_ID,
                notification("Stop failed — open OrderFlow to retry", true));
            scheduler.schedule(this::pollEngine, 15, java.util.concurrent.TimeUnit.SECONDS);
        }
    }

    private void clearStoredCredentials() {
        getSharedPreferences("engine_notification", MODE_PRIVATE).edit().clear().apply();
        apiBase = "";
        token = "";
    }

    private JSONObject request(String method, String path) throws Exception {
        HttpURLConnection connection = (HttpURLConnection) new URL(apiBase.replaceAll("/+$", "") + path).openConnection();
        connection.setRequestMethod(method);
        connection.setConnectTimeout(7000);
        connection.setReadTimeout(7000);
        connection.setRequestProperty("X-Control-Token", token);
        connection.setRequestProperty("Accept", "application/json");
        try {
            int code = connection.getResponseCode();
            InputStream stream = code >= 200 && code < 400 ? connection.getInputStream() : connection.getErrorStream();
            StringBuilder body = new StringBuilder();
            if (stream != null) {
                try (BufferedReader reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
                    String line; while ((line = reader.readLine()) != null) body.append(line);
                }
            }
            if (code < 200 || code >= 300) throw new Exception("Backend returned HTTP " + code);
            return new JSONObject(body.toString());
        } finally { connection.disconnect(); }
    }

    private Notification notification(String text, boolean showStop) {
        Intent open = getPackageManager().getLaunchIntentForPackage(getPackageName());
        PendingIntent openPending = open == null ? null : PendingIntent.getActivity(this, 1, open,
            PendingIntent.FLAG_UPDATE_CURRENT | (Build.VERSION.SDK_INT >= 23 ? PendingIntent.FLAG_IMMUTABLE : 0));
        NotificationCompat.Builder builder = new NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(android.R.drawable.ic_media_play)
            .setContentTitle("OrderFlow Engine")
            .setContentText(text)
            .setStyle(new NotificationCompat.BigTextStyle().bigText(text))
            .setOngoing(true).setOnlyAlertOnce(true).setPriority(NotificationCompat.PRIORITY_LOW);
        if (openPending != null) builder.setContentIntent(openPending);
        if (showStop) {
            Intent stop = new Intent(this, EngineNotificationService.class);
            stop.setAction(ACTION_STOP);
            PendingIntent stopPending = PendingIntent.getService(this, 2, stop,
                PendingIntent.FLAG_UPDATE_CURRENT | (Build.VERSION.SDK_INT >= 23 ? PendingIntent.FLAG_IMMUTABLE : 0));
            builder.addAction(android.R.drawable.ic_media_pause, "Stop Engine", stopPending);
        }
        return builder.build();
    }

    private void createChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            NotificationChannel channel = new NotificationChannel(CHANNEL_ID, "OrderFlow engine",
                NotificationManager.IMPORTANCE_LOW);
            channel.setDescription("Shows backend trading engine status and provides a stop action.");
            NotificationManager manager = getSystemService(NotificationManager.class);
            if (manager != null) manager.createNotificationChannel(channel);
        }
    }

    @Override public void onDestroy() {
        stopping = true;
        scheduler.shutdownNow();
        super.onDestroy();
    }
    @Override public IBinder onBind(Intent intent) { return null; }
}