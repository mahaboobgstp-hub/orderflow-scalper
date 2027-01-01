package com.orderflowscalper.remote;

import android.Manifest;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.os.Build;
import com.getcapacitor.PermissionState;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;
import com.getcapacitor.annotation.Permission;

@CapacitorPlugin(name = "EngineNotification", permissions = {
    @Permission(alias = "notifications", strings = { Manifest.permission.POST_NOTIFICATIONS })
})
public class EngineNotificationPlugin extends Plugin {
    @PluginMethod
    public void startMonitoring(PluginCall call) {
        if (Build.VERSION.SDK_INT >= 33 && getPermissionState("notifications") != PermissionState.GRANTED) {
            requestPermissionForAlias("notifications", call, "notificationsPermissionCallback");
            return;
        }
        startService(call);
    }

    @com.getcapacitor.annotation.PermissionCallback
    private void notificationsPermissionCallback(PluginCall call) {
        if (getPermissionState("notifications") != PermissionState.GRANTED) {
            call.reject("Notification permission is required to show the engine status.");
            return;
        }
        startService(call);
    }

    private void startService(PluginCall call) {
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