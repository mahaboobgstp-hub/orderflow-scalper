package com.orderflowscalper.remote;

import android.content.Intent;
import android.os.Build;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;

@CapacitorPlugin(name = "EngineNotification")
public class EngineNotificationPlugin extends Plugin {
    @PluginMethod
    public void startMonitoring(PluginCall call) {
        String apiBase = call.getString("apiBase", "").trim();
        String token = call.getString("controlToken", "").trim();
        if (apiBase.isEmpty() || token.isEmpty()) {
            call.reject("Backend URL and operator token are required.");
            return;
        }
        Intent intent = new Intent(getContext(), EngineNotificationService.class);
        intent.setAction(EngineNotificationService.ACTION_START);
        intent.putExtra(EngineNotificationService.EXTRA_API_BASE, apiBase);
        intent.putExtra(EngineNotificationService.EXTRA_TOKEN, token);
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) getContext().startForegroundService(intent);
            else getContext().startService(intent);
            call.resolve();
        } catch (Exception error) {
            call.reject("Could not start engine notification service.", error);
        }
    }

    @PluginMethod
    public void stopMonitoring(PluginCall call) {
        Intent intent = new Intent(getContext(), EngineNotificationService.class);
        intent.setAction(EngineNotificationService.ACTION_STOP_LOCAL);
        getContext().startService(intent);
        call.resolve();
    }
}