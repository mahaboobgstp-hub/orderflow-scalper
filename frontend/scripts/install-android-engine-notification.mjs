import fs from "node:fs";
import path from "node:path";

const root = process.cwd();
const android = path.join(root, "android");
const manifestPath = path.join(android, "app/src/main/AndroidManifest.xml");
const javaRoot = path.join(android, "app/src/main/java");
const config = JSON.parse(fs.readFileSync(path.join(root, "capacitor.config.json"), "utf8"));
const packageName = String(config.appId || "").trim();
if (!packageName) throw new Error("Capacitor appId is missing.");

function findFile(directory, filename) {
  for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
    const candidate = path.join(directory, entry.name);
    if (entry.isDirectory()) {
      const found = findFile(candidate, filename);
      if (found) return found;
    } else if (entry.isFile() && entry.name === filename) return candidate;
  }
  return null;
}

const activityPath = findFile(javaRoot, "MainActivity.java");
if (!activityPath) throw new Error("Capacitor generated MainActivity.java was not found.");
const activity = fs.readFileSync(activityPath, "utf8");
const packageDir = path.dirname(activityPath);

for (const name of ["EngineNotificationPlugin.java", "EngineNotificationService.java"]) {
  const source = fs.readFileSync(path.join(root, "android-native", name), "utf8");
  fs.writeFileSync(path.join(packageDir, name), source.replace(/^package\s+[\w.]+;/m, "package " + packageName + ";"));
}

let next = fs.readFileSync(manifestPath, "utf8");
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

if (!activity.includes("EngineNotificationPlugin")) {
  const updated = activity.replace(
    "public class MainActivity extends BridgeActivity {",
    "public class MainActivity extends BridgeActivity {\n    @Override\n    public void onCreate(android.os.Bundle savedInstanceState) {\n        registerPlugin(EngineNotificationPlugin.class);\n        super.onCreate(savedInstanceState);\n    }"
  );
  if (updated === activity) throw new Error("Could not register EngineNotificationPlugin in MainActivity.");
  fs.writeFileSync(activityPath, updated);
}
