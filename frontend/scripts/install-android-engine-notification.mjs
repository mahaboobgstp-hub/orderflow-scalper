import fs from "node:fs";
import path from "node:path";

const root = process.cwd();
const android = path.join(root, "android");
const manifestPath = path.join(android, "app/src/main/AndroidManifest.xml");
const activityPath = path.join(android, "app/src/main/java/com/orderflowscalper/remote/MainActivity.java");
const sourceDir = path.join(root, "android-native");
const packageDir = path.join(android, "app/src/main/java/com/orderflowscalper/remote");
fs.mkdirSync(packageDir, { recursive: true });
for (const name of ["EngineNotificationPlugin.java", "EngineNotificationService.java"]) {
  fs.copyFileSync(path.join(sourceDir, name), path.join(packageDir, name));
}

const manifest = fs.readFileSync(manifestPath, "utf8");
let next = manifest;
if (!next.includes("android.permission.FOREGROUND_SERVICE")) {
  next = next.replace("<application", [
    '<uses-permission android:name="android.permission.FOREGROUND_SERVICE" />',
    '<uses-permission android:name="android.permission.FOREGROUND_SERVICE_DATA_SYNC" />',
    '<uses-permission android:name="android.permission.POST_NOTIFICATIONS" />',
    "<application"
  ].join("\n"));
}
if (!next.includes("EngineNotificationService")) {
  next = next.replace("</application>", [
    '        <service android:name=".EngineNotificationService" android:exported="false" android:foregroundServiceType="dataSync" />',
    "    </application>"
  ].join("\n"));
}
fs.writeFileSync(manifestPath, next);

const activity = fs.readFileSync(activityPath, "utf8");
if (!activity.includes("EngineNotificationPlugin")) {
  const updated = activity
    .replace("import com.getcapacitor.BridgeActivity;", "import com.getcapacitor.BridgeActivity;\nimport com.orderflowscalper.remote.EngineNotificationPlugin;")
    .replace("public class MainActivity extends BridgeActivity {", "public class MainActivity extends BridgeActivity {\n    @Override\n    public void onCreate(android.os.Bundle savedInstanceState) {\n        registerPlugin(EngineNotificationPlugin.class);\n        super.onCreate(savedInstanceState);\n    }");
  fs.writeFileSync(activityPath, updated);
}
