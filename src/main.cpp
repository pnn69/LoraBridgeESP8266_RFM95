/*
 * LoRaBridge ESP8266 + RFM95 + MQTT + OTA + Web Monitor
 *
 * Receives LoRa messages, publishes them to MQTT, sends MQTT commands over
 * LoRa, handles ACKs and mailbox messages, and displays recent radio traffic.
 * Monitor: http://<bridge-ip>/
 *
 * This version adds documentation and consistent formatting. Credentials
 * and MQTT_CLIENT_ID are supplied by secrets.h.
 */

#include <Arduino.h>
#include <ESP8266WiFi.h>
#include <ESP8266WebServer.h>
#include <WiFiManager.h>
#include <ArduinoOTA.h>
#include <PubSubClient.h>
#include <RadioLib.h>
#include <ArduinoJson.h>
#include <time.h>
#include "secrets.h"

// ============================================================================
// Configuration: network, MQTT, time, and radio
// ============================================================================
const char* OTAhost = "LoraMqttBridgeA";
const char* MQTT_SERVER = "192.168.1.11";
const uint16_t MQTT_PORT = 1883;
const char* MQTT_USER = "alibabba";
// MQTT_PASSWORD and MQTT_CLIENT_ID are defined in secrets.h.
const char* TOPIC_TX = "lorabridge/tx";
const char* TOPIC_RX_PREFIX = "lorabridge/rx/";
const char* TOPIC_ACK_PREFIX = "lorabridge/ack/";
const char* TOPIC_STATUS = "lorabridge/status";
const char* TOPIC_IP = "lorabridge/ip";
const char* WIFI_AP_NAME = "LoRaBridge-Setup";

// Amsterdam local time, with automatic CET/CEST daylight-saving transitions.
const char* TIME_ZONE = "CET-1CEST,M3.5.0/2,M10.5.0/3";
const char* NTP_SERVER_1 = "nl.pool.ntp.org";
const char* NTP_SERVER_2 = "pool.ntp.org";

SX1276 radio = new Module(15, 5, 4, RADIOLIB_NC);
ConfigLoRa_t config;
const size_t MAX_LORA_PACKET = 240;
const uint32_t LORA_RX_TIMEOUT_MS = 1000;
const uint8_t MAX_TX_ATTEMPTS = 3;
const uint32_t ACK_TIMEOUT_MS = 5000;
const unsigned long WIFI_RETRY_INTERVAL = 10000;
const unsigned long MQTT_RETRY_INTERVAL = 5000;

// ============================================================================
// Global objects and command state
// ============================================================================
WiFiClient wifiClient;
PubSubClient mqtt(wifiClient);
WiFiManager wifiManager;
ESP8266WebServer server(80);

unsigned long lastWiFiAttempt = 0;
unsigned long lastMQTTAttempt = 0;
bool otaInProgress = false;
bool radioReady = false;
bool commandPending = false;
String activePacket;
String activeDestination;
uint32_t activeCommandId = 0;
uint8_t txAttempts = 0;
unsigned long nextAttemptAt = 0;

// ============================================================================
// Radio event log: fixed-size ring buffer, newest entries overwrite oldest
// ============================================================================
const uint8_t LOG_SIZE = 20;
struct RadioEvent {
  unsigned long ms;
  time_t epoch;              // Zero if NTP time was unavailable.
  char direction[3];
  char from[34];
  char to[34];
  char command[24];
  char lastHop[34];
  char route[128];
  int16_t hops;              // -1 means absent.
  int16_t ackPos;            // -1 means absent.
  uint32_t id;
  float rssi;
  float snr;
  char mqttStatus[16];
  char ackStatus[20];
  char detail[40];
  char payload[256];
};

RadioEvent events[LOG_SIZE];
uint8_t eventNext = 0;
uint8_t eventCount = 0;
uint32_t totalRx = 0;
uint32_t totalTx = 0;

// Forward declaration: node names are checked when parsing event routes.
bool validNodeName(const char* node);

/** Print a diagnostic message to the serial monitor. */
void debug(const String& s) {
  Serial.println(s);
}

/** Copy a C string into a fixed-size buffer without overflowing it. */
void copyField(char* dest, size_t capacity, const char* value) {
  if (!value) value = "";
  snprintf(dest, capacity, "%s", value);
}

/** Read a JSON string property, returning an empty string if unavailable. */
const char* jsonText(JsonDocument& doc, const char* key) {
  return doc[key].is<const char*>() ? doc[key].as<const char*>() : "";
}

/** Read a command ID as an unsigned 32-bit integer; return zero if absent. */
uint32_t jsonId(JsonDocument& doc) {
  return doc["id"].is<uint32_t>() ? doc["id"].as<uint32_t>() : 0;
}

/**
 * Record one radio TX or RX event in the circular monitor buffer.
 * Extract addressing, route, ID, and command fields when payload is JSON.
 * Return the buffer index so the caller can update MQTT and ACK results.
 */
int logRadioEvent(const char* direction, const String& payload,
                  float rssi, float snr, const char* detail = "") {
  uint8_t index = eventNext;
  RadioEvent& e = events[index];
  memset(&e, 0, sizeof(e));

  e.ms = millis();
  time_t now = time(nullptr);
  e.epoch = now > 1700000000 ? now : 0;
  copyField(e.direction, sizeof(e.direction), direction);
  e.rssi = rssi;
  e.snr = snr;
  e.hops = -1;
  e.ackPos = -1;
  copyField(e.mqttStatus, sizeof(e.mqttStatus), "n/a");
  copyField(e.ackStatus, sizeof(e.ackStatus), "n/a");
  copyField(e.detail, sizeof(e.detail), detail);
  copyField(e.payload, sizeof(e.payload), payload.c_str());

  JsonDocument doc;
  if (!deserializeJson(doc, payload)) {
    copyField(e.from, sizeof(e.from), jsonText(doc, "from"));
    copyField(e.to, sizeof(e.to), jsonText(doc, "to"));
    const char* command = jsonText(doc, "cmd");
    if (!*command) command = jsonText(doc, "type");
    copyField(e.command, sizeof(e.command), command);
    e.id = jsonId(doc);
    if (doc["hops"].is<int>()) e.hops = doc["hops"].as<int>();
    if (doc["ackPos"].is<int>()) e.ackPos = doc["ackPos"].as<int>();

    JsonArrayConst path = doc["path"].as<JsonArrayConst>();
    if (!path.isNull() && path.size() > 0) {
      String route;
      for (JsonVariantConst item : path) {
        const char* name = item.as<const char*>();
        if (!name || !validNodeName(name)) {
          route = "";
          break;
        }
        if (route.length()) route += " -> ";
        route += name;
        copyField(e.lastHop, sizeof(e.lastHop), name);
      }
      copyField(e.route, sizeof(e.route), route.c_str());
    }
  } else {
    copyField(e.command, sizeof(e.command), "invalid JSON");
  }

  eventNext = (eventNext + 1) % LOG_SIZE;
  if (eventCount < LOG_SIZE) ++eventCount;
  if (!strcmp(direction, "RX")) ++totalRx;
  else ++totalTx;
  return index;
}

/** Update the MQTT delivery result of an existing monitor entry. */
void setMqttStatus(int index, const char* status) {
  if (index >= 0 && index < LOG_SIZE)
    copyField(events[index].mqttStatus, sizeof(events[index].mqttStatus), status);
}

/** Update the ACK or transmission result of an existing monitor entry. */
void setAckStatus(int index, const char* status) {
  if (index >= 0 && index < LOG_SIZE)
    copyField(events[index].ackStatus, sizeof(events[index].ackStatus), status);
}

/** Add a short explanatory detail to an existing monitor entry. */
void setDetail(int index, const char* detail) {
  if (index >= 0 && index < LOG_SIZE)
    copyField(events[index].detail, sizeof(events[index].detail), detail);
}

// ============================================================================
// Web monitor: HTML is stored in flash; live event data comes from JSON
// ============================================================================
const char MONITOR_HTML[] PROGMEM = R"HTML(
<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>LoRaBridge Monitor</title><style>
:root{font-family:system-ui,Arial,sans-serif;color-scheme:light dark}
body{max-width:1200px;margin:20px auto;padding:0 12px}
h1{font-size:1.45rem}#summary{margin:12px 0;padding:12px;border-radius:8px;background:rgba(128,128,128,.13);line-height:1.8}
.wrap{overflow-x:auto}table{border-collapse:collapse;width:100%;font-size:.86rem}
th,td{padding:8px;border-bottom:1px solid #8886;text-align:left;white-space:nowrap}
th{background:rgba(128,128,128,.13)}.ok{color:#16823b}.bad{color:#d14a43}
pre{white-space:pre-wrap;overflow-wrap:anywhere;max-width:850px;margin:6px 0}
details{max-width:850px}small{opacity:.75}
</style></head><body><h1>LoRaBridge Monitor</h1>
<div id="summary" aria-live="polite">Loading...</div>
<p><small>Last 20 radio events, newest first. Last hop is derived from the final path entry (reported by the packet, not radio hardware). Times are Amsterdam local time when NTP is available; otherwise uptime. ACK TX OK means radio transmission succeeded, not that the remote node received it.</small></p>
<div class="wrap"><table><thead><tr><th>Time (Amsterdam)</th><th>Dir</th><th>From</th><th>To</th><th>Command</th><th>ID</th><th>Last hop</th><th>Hops</th><th>Route</th><th>RSSI</th><th>SNR</th><th>MQTT</th><th>ACK</th><th>Details / JSON</th></tr></thead><tbody id="rows"></tbody></table></div>
<script>
const root=document.getElementById('rows'),summary=document.getElementById('summary');
function cell(tr,text){const td=document.createElement('td');td.textContent=text==null?'':String(text);tr.appendChild(td);return td}
function uptime(ms){let s=Math.floor(ms/1000);const d=Math.floor(s/86400);s%=86400;return (d?d+'d ':'')+String(Math.floor(s/3600)).padStart(2,'0')+':'+String(Math.floor(s%3600/60)).padStart(2,'0')+':'+String(s%60).padStart(2,'0')}
function eventTime(e){return e.localTime||('uptime '+uptime(e.ms))}
async function refresh(){try{const response=await fetch('/api/messages',{cache:'no-store'});if(!response.ok)throw Error('HTTP '+response.status);const data=await response.json();
summary.textContent='Wi-Fi: '+(data.wifi?'connected':'offline')+' | IP: '+data.ip+' | MQTT: '+(data.mqtt?'connected':'offline')+' | LoRa: '+(data.radio?'ready':'offline')+' | Amsterdam: '+(data.localTime||'NTP pending')+' | Uptime: '+uptime(data.uptime)+' | Free heap: '+data.heap+' B | RX: '+data.rx+' | TX: '+data.tx;
root.replaceChildren();for(const e of data.messages){const tr=document.createElement('tr');cell(tr,eventTime(e));cell(tr,e.direction);cell(tr,e.from);cell(tr,e.to);cell(tr,e.command);cell(tr,e.id);cell(tr,e.lastHop||'-');cell(tr,e.hops===null?'-':e.hops);cell(tr,e.route||'-');cell(tr,e.direction==='RX'?e.rssi:'-');cell(tr,e.direction==='RX'?e.snr:'-');cell(tr,e.mqtt);cell(tr,e.ack);
const td=document.createElement('td'),details=document.createElement('details'),label=document.createElement('summary'),pre=document.createElement('pre');label.textContent=e.detail||'View JSON';pre.textContent=(e.ackPos!==null?'ACK return position: '+e.ackPos+'\n':'')+e.payload;details.append(label,pre);td.append(details);tr.append(td);root.append(tr)}
}catch(error){summary.textContent='Monitor update failed: '+error.message}}
refresh();setInterval(refresh,2000);
</script></body></html>
)HTML";

/** Convert an NTP epoch timestamp to Amsterdam local time for display. */
String amsterdamTime(time_t epoch) {
  if (epoch <= 1700000000) return "";
  struct tm local;
  localtime_r(&epoch, &local);
  char text[24];
  strftime(text, sizeof(text), "%Y-%m-%d %H:%M:%S", &local);
  return String(text);
}

/** Start background NTP synchronization with automatic daylight saving. */
void setupNTP() {
  configTime(TIME_ZONE, NTP_SERVER_1, NTP_SERVER_2);
  debug("[NTP] Amsterdam timezone configured; waiting for synchronization");
}

/** Build the JSON response consumed by the monitor every two seconds. */
void handleMessages() {
  JsonDocument doc;
  doc["wifi"] = (WiFi.status() == WL_CONNECTED);
  doc["ip"] = WiFi.localIP().toString();
  doc["mqtt"] = mqtt.connected();
  doc["radio"] = radioReady;
  time_t now = time(nullptr);
  doc["localTime"] = amsterdamTime(now);
  doc["uptime"] = millis();
  doc["heap"] = ESP.getFreeHeap();
  doc["rx"] = totalRx;
  doc["tx"] = totalTx;

  JsonArray messages = doc["messages"].to<JsonArray>();
  for (uint8_t n = 0; n < eventCount; ++n) {
    uint8_t index = (eventNext + LOG_SIZE - 1 - n) % LOG_SIZE;
    const RadioEvent& e = events[index];
    JsonObject item = messages.add<JsonObject>();
    item["ms"] = e.ms;
    item["localTime"] = amsterdamTime(e.epoch);
    item["direction"] = e.direction;
    item["from"] = e.from;
    item["to"] = e.to;
    item["command"] = e.command;
    item["id"] = e.id;
    item["lastHop"] = e.lastHop;
    item["route"] = e.route;
    if (e.hops >= 0) item["hops"] = e.hops;
    else item["hops"] = nullptr;
    if (e.ackPos >= 0) item["ackPos"] = e.ackPos;
    else item["ackPos"] = nullptr;
    item["rssi"] = e.rssi;
    item["snr"] = e.snr;
    item["mqtt"] = e.mqttStatus;
    item["ack"] = e.ackStatus;
    item["detail"] = e.detail;
    item["payload"] = e.payload;
  }

  String response;
  response.reserve(18000);
  serializeJson(doc, response);
  server.send(200, "application/json; charset=utf-8", response);
}

/** Register the monitor page and JSON endpoint, then start HTTP port 80. */
void setupWeb() {
  server.on("/", HTTP_GET, []() {
    server.send_P(200, "text/html", MONITOR_HTML);
  });
  server.on("/api/messages", HTTP_GET, handleMessages);
  server.onNotFound([]() {
    server.send(404, "text/plain", "Not found");
  });
  server.begin();
  debug("[WEB] http://" + WiFi.localIP().toString() + "/");
}

// ============================================================================
// Address validation and command status
// ============================================================================

/** Accept node names of 1-32 letters, digits, underscores, or hyphens. */
bool validNodeName(const char* node) {
  if (!node) return false;
  size_t len = strlen(node);
  if (!len || len > 32) return false;
  for (size_t i = 0; i < len; ++i) {
    char c = node[i];
    if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
          (c >= '0' && c <= '9') || c == '_' || c == '-')) return false;
  }
  return true;
}

/** Publish queued, busy, or timeout status to lorabridge/ack/<node>. */
void publishCommandStatus(const String& node, uint32_t id,
                          const char* status, uint8_t attempts) {
  if (!mqtt.connected()) return;
  JsonDocument doc;
  doc["id"] = id;
  doc["to"] = node;
  doc["status"] = status;
  doc["attempts"] = attempts;
  String payload;
  serializeJson(doc, payload);
  String topic = String(TOPIC_ACK_PREFIX) + node;
  if (!mqtt.publish(topic.c_str(), payload.c_str(), false))
    debug("[MQTT] Command status publish failed");
}

// ============================================================================
// Wi-Fi and OTA
// ============================================================================

/** Connect using saved Wi-Fi credentials or open the setup access point. */
void setupWiFi() {
  WiFi.mode(WIFI_STA);
  WiFi.hostname(OTAhost);
  WiFi.setAutoReconnect(true);
  debug("Starting WiFiManager...");
  if (!wifiManager.autoConnect(WIFI_AP_NAME)) ESP.restart();
  debug("WiFi connected: " + WiFi.localIP().toString());
}

/** Request reconnection at most once every ten seconds when Wi-Fi is down. */
void maintainWiFi() {
  if (WiFi.status() == WL_CONNECTED) return;
  if (millis() - lastWiFiAttempt < WIFI_RETRY_INTERVAL) return;
  lastWiFiAttempt = millis();
  WiFi.reconnect();
}

/**
 * Configure Arduino OTA updates.
 * Before updating, publish retained offline status, disconnect MQTT,
 * and put the radio to sleep. Restart on an OTA error.
 */
void setup_OTA() {
  ArduinoOTA.setHostname(OTAhost);
  ArduinoOTA.onStart([]() {
    otaInProgress = true;
    if (mqtt.connected()) {
      mqtt.publish(TOPIC_STATUS, "offline", true);
      mqtt.loop();
    }
    mqtt.disconnect();
    radio.sleep();
    debug("OTA started");
  });
  ArduinoOTA.onEnd([]() { debug("OTA complete"); });
  ArduinoOTA.onProgress([](unsigned int progress, unsigned int total) {
    if (total) Serial.printf("OTA: %u%%\r", (progress * 100) / total);
  });
  ArduinoOTA.onError([](ota_error_t error) {
    Serial.printf("OTA error: %u\n", error);
    ESP.restart();
  });
  ArduinoOTA.begin();
}

// ============================================================================
// MQTT command reception and connection
// ============================================================================

/**
 * Receive MQTT commands from lorabridge/tx.
 * Validate the JSON destination and ID, then queue one command for LoRa.
 * A second command receives 'busy' while the first awaits its ACK.
 */
void mqttCallback(char* topic, byte* payload, unsigned int length) {
  if (otaInProgress || String(topic) != TOPIC_TX) return;
  if (!length || length > MAX_LORA_PACKET) return;

  String packet;
  packet.reserve(length);
  for (unsigned int i = 0; i < length; ++i) packet += (char)payload[i];

  JsonDocument doc;
  if (deserializeJson(doc, packet)) {
    debug("[MQTT] Invalid JSON");
    return;
  }
  const char* destination = doc["to"];
  if (!validNodeName(destination) || !doc["id"].is<uint32_t>()) {
    debug("[MQTT] Invalid destination or ID");
    return;
  }

  uint32_t id = doc["id"].as<uint32_t>();
  if (commandPending) {
    publishCommandStatus(String(destination), id, "busy", 0);
    return;
  }
  activePacket = packet;
  activeDestination = String(destination);
  activeCommandId = id;
  txAttempts = 0;
  nextAttemptAt = 0;
  commandPending = true;
  publishCommandStatus(activeDestination, activeCommandId, "queued", 0);
  debug("[COMMAND] Queued: " + activePacket);
}

/**
 * Reconnect to MQTT, announce online status, publish the retained IP address,
 * and subscribe to outgoing commands. Last Will reports unexpected disconnects.
 */
void connectMQTT() {
  if (WiFi.status() != WL_CONNECTED || mqtt.connected()) return;
  if (millis() - lastMQTTAttempt < MQTT_RETRY_INTERVAL) return;
  lastMQTTAttempt = millis();

  bool ok;
  if (strlen(MQTT_USER)) {
    ok = mqtt.connect(MQTT_CLIENT_ID, MQTT_USER, MQTT_PASSWORD,
                      TOPIC_STATUS, 0, true, "offline");
  } else {
    ok = mqtt.connect(MQTT_CLIENT_ID, TOPIC_STATUS, 0, true, "offline");
  }

  if (ok) {
    mqtt.publish(TOPIC_STATUS, "online", true);
    String currentIP = WiFi.localIP().toString();
    if (mqtt.publish(TOPIC_IP, currentIP.c_str(), true))
      debug("[MQTT] IP published: " + currentIP);
    else
      debug("[MQTT] IP publish failed");
    mqtt.subscribe(TOPIC_TX);
    debug("[MQTT] Connected");
  } else {
    debug("[MQTT] Connect failed: " + String(mqtt.state()));
  }
}

// ============================================================================
// Outgoing LoRa commands and acknowledgement handling
// ============================================================================

/**
 * Transmit the queued MQTT command and record the attempt.
 * Earlier unacknowledged attempts are marked as retried; each attempt waits
 * five seconds for an ACK. The ACK identifies the command, not the attempt.
 */
void transmitPendingCommand() {
  if (!commandPending || otaInProgress || !radioReady) return;

  if (txAttempts > 0) {
    for (uint8_t n = 0; n < eventCount; ++n) {
      uint8_t i = (eventNext + LOG_SIZE - 1 - n) % LOG_SIZE;
      if (!strcmp(events[i].direction, "TX") &&
          events[i].id == activeCommandId &&
          activeDestination == events[i].to &&
          !strcmp(events[i].ackStatus, "waiting RX")) {
        setAckStatus(i, "retried/no ACK");
        break;
      }
    }
  }

  ++txAttempts;
  debug("[TX] Attempt " + String(txAttempts) + ": " + activePacket);
  int16_t result = radio.transmit(activePacket);
  String attemptDetail = "MQTT command attempt " + String(txAttempts);
  int entry = logRadioEvent("TX", activePacket, 0, 0, attemptDetail.c_str());
  setMqttStatus(entry, "source MQTT");
  setAckStatus(entry, result == RADIOLIB_ERR_NONE ? "waiting RX" : "TX failed");
  if (result != RADIOLIB_ERR_NONE) setDetail(entry, "Radio transmit failed");
  debug("[TX] Result: " + String(result));
  nextAttemptAt = millis() + ACK_TIMEOUT_MS;
}

/** Retry a queued command after ACK timeout, up to three attempts total. */
void processPendingCommand() {
  if (!commandPending || otaInProgress) return;
  if (!txAttempts) {
    transmitPendingCommand();
    return;
  }
  if ((int32_t)(millis() - nextAttemptAt) < 0) return;

  if (txAttempts >= MAX_TX_ATTEMPTS) {
    publishCommandStatus(activeDestination, activeCommandId, "timeout", txAttempts);
    for (uint8_t n = 0; n < eventCount; ++n) {
      uint8_t i = (eventNext + LOG_SIZE - 1 - n) % LOG_SIZE;
      if (!strcmp(events[i].direction, "TX") &&
          events[i].id == activeCommandId &&
          activeDestination == events[i].to) {
        setAckStatus(i, "timeout");
        break;
      }
    }
    commandPending = false;
    activePacket = "";
    activeDestination = "";
    return;
  }
  transmitPendingCommand();
}

/**
 * Handle an ACK addressed to the bridge.
 * Publish a cleaned ACK to MQTT and, if it matches the active command,
 * mark the latest waiting transmission and cancel further retries.
 */
void processAck(JsonDocument& doc, const String& packet, int rxEntry) {
  const char* from = doc["from"];
  const char* destination = doc["to"];
  if (!validNodeName(from) || !doc["id"].is<uint32_t>() ||
      !destination || strcmp(destination, "bridge")) return;

  uint32_t id = doc["id"].as<uint32_t>();
  debug("[ACK] " + packet);
  setAckStatus(rxEntry, "ACK received");
  JsonDocument clean;
  clean["type"] = "ack";
  clean["id"] = id;
  clean["from"] = from;
  clean["status"] = doc["status"] | "accepted";
  String payload;
  String topic = String(TOPIC_ACK_PREFIX) + from;
  serializeJson(clean, payload);
  bool published = mqtt.connected() && mqtt.publish(topic.c_str(), payload.c_str(), false);
  setMqttStatus(rxEntry, published ? "published" : "failed/offline");

  if (commandPending && id == activeCommandId && String(from) == activeDestination) {
    for (uint8_t n = 0; n < eventCount; ++n) {
      uint8_t i = (eventNext + LOG_SIZE - 1 - n) % LOG_SIZE;
      if (!strcmp(events[i].direction, "TX") && events[i].id == id &&
          String(events[i].to) == activeDestination &&
          !strcmp(events[i].ackStatus, "waiting RX")) {
        setAckStatus(i, "ACK after TX");
        break;
      }
    }
    commandPending = false;
    activePacket = "";
    activeDestination = "";
    txAttempts = 0;
    nextAttemptAt = 0;
    debug("[ACK] Matching command ACK; retries cancelled");
  }
}

// ============================================================================
// Mailbox: duplicate suppression, MQTT forwarding, and RadioHead ACKs
// ============================================================================
const uint8_t MAILBOX_CACHE_SIZE = 16;
uint32_t mailboxIds[MAILBOX_CACHE_SIZE] = {};
uint8_t mailboxCacheIndex = 0;

/** Check whether a mailbox message ID is still in the recent-ID cache. */
bool mailboxMessageSeen(uint32_t id) {
  for (uint8_t i = 0; i < MAILBOX_CACHE_SIZE; ++i)
    if (mailboxIds[i] == id) return true;
  return false;
}

/** Remember a successfully processed mailbox ID to suppress duplicate actions. */
void rememberMailboxMessage(uint32_t id) {
  mailboxIds[mailboxCacheIndex] = id;
  mailboxCacheIndex = (mailboxCacheIndex + 1) % MAILBOX_CACHE_SIZE;
}

// Defined below; adds the four-byte RadioHead header to outgoing ACKs.
int16_t sendRadioHeadMailboxAck(const String& json);

/**
 * Validate and process mailbox mail, open_door, and heartbeat commands.
 * New messages are published to MQTT; open_door also triggers Domoticz idx 12.
 * Duplicate IDs are not published again, but still receive an ACK.
 * If MQTT publishing fails, no ACK is sent so the mailbox can retry.
 */
void processMailboxMessage(JsonDocument& doc, bool radioHeadMailbox, int rxEntry) {
  const char* from = doc["from"] | "";
  const char* origin = doc["origin"] | "";
  const char* to = doc["to"] | "";
  const char* cmd = doc["cmd"] | "";

  if (strcmp(from, "mailbox") || strcmp(origin, "mailbox") ||
      strcmp(to, "bridge") || (strcmp(cmd, "mail") &&
      strcmp(cmd, "open_door") && strcmp(cmd, "heartbeat"))) {
    debug("[MAILBOX] Invalid addressing/command");
    setDetail(rxEntry, "Invalid mailbox addressing");
    return;
  }

  // Original battery-validation condition retained unchanged.
  if (!doc["id"].is<uint32_t>() || !doc["count"].is<uint8_t>() ||
      doc["battery_mv"].is<int32_t>()) {
    debug("[MAILBOX] Invalid ID/count/battery");
    setDetail(rxEntry, "Invalid ID/count/battery");
    return;
  }
  uint32_t id = doc["id"].as<uint32_t>();
  if (!id) return;

  JsonArray path = doc["path"].as<JsonArray>();
  if (path.isNull() || path.size() < 1 || path.size() > 6 ||
      path[0].as<String>() != "mailbox") {
    debug("[MAILBOX] Invalid path");
    return;
  }
  for (JsonVariant item : path) {
    if (!validNodeName(item.as<const char*>())) {
      debug("[MAILBOX] Invalid path node");
      return;
    }
  }

  if (!mailboxMessageSeen(id)) {
    if (!strcmp(cmd, "open_door")) {
      const char* doorTopic = "domoticz/out";
      const char* doorPayload = "{\"idx\":12,\"nvalue\":1}";
      debug("[MAILBOX] Open door request received");
      if (!mqtt.publish(doorTopic, doorPayload, false)) {
        debug("[MAILBOX] Domoticz publish failed; no ACK");
        setMqttStatus(rxEntry, "failed/offline");
        setAckStatus(rxEntry, "not sent");
        return;
      }
      debug("[MAILBOX] Domoticz door command published");
    }
    if (!mqtt.connected()) {
      debug("[MAILBOX] MQTT offline; no ACK");
      setMqttStatus(rxEntry, "offline");
      setAckStatus(rxEntry, "not sent");
      return;
    }

    String topic = String(TOPIC_RX_PREFIX) + "mailbox";
    String payload;
    serializeJson(doc, payload);
    if (!mqtt.publish(topic.c_str(), payload.c_str(), false)) {
      debug("[MAILBOX] MQTT publish failed; no ACK");
      setMqttStatus(rxEntry, "failed");
      setAckStatus(rxEntry, "not sent");
      return;
    }
    rememberMailboxMessage(id);
    setMqttStatus(rxEntry, "published");
    debug("[MAILBOX] Published: " + payload);
  } else {
    debug("[MAILBOX] Duplicate; MQTT publish skipped");
    setMqttStatus(rxEntry, "duplicate");
    setDetail(rxEntry, "Duplicate mailbox ID");
  }

  // Copy the inbound route into the return ACK for mesh forwarding.
  JsonDocument ack;
  ack["type"] = "ack";
  ack["id"] = id;
  ack["from"] = "bridge";
  ack["to"] = "mailbox";
  ack["origin"] = "mailbox";
  ack["status"] = "accepted";
  JsonArray ackPath = ack["path"].to<JsonArray>();
  for (JsonVariant item : path) ackPath.add(item.as<const char*>());
  ack["ackPos"] = (int)ackPath.size() - 1;

  String ackPayload;
  serializeJson(ack, ackPayload);
  debug("[MAILBOX] ACK TX: " + ackPayload);
  int16_t result = radioHeadMailbox ? sendRadioHeadMailboxAck(ackPayload)
                                    : radio.transmit(ackPayload);
  int ackEntry = logRadioEvent("TX", ackPayload, 0, 0,
                               radioHeadMailbox ? "RadioHead mailbox ACK" : "Mailbox ACK");
  setAckStatus(ackEntry, result == RADIOLIB_ERR_NONE ? "TX OK" : "TX failed");
  setAckStatus(rxEntry, result == RADIOLIB_ERR_NONE ? "ACK TX OK" : "ACK TX failed");
  debug("[MAILBOX] ACK result: " + String(result));
}

/** Add RadioHead's FF FF 00 00 header to a mailbox ACK and transmit it. */
int16_t sendRadioHeadMailboxAck(const String& json) {
  if (json.length() + 4 > MAX_LORA_PACKET) return -1;
  uint8_t raw[MAX_LORA_PACKET];
  raw[0] = 0xFF;
  raw[1] = 0xFF;
  raw[2] = 0x00;
  raw[3] = 0x00;
  memcpy(raw + 4, json.c_str(), json.length());
  return radio.transmit(raw, json.length() + 4);
}

// ============================================================================
// Incoming LoRa packets
// ============================================================================

/**
 * Receive one LoRa packet and dispatch it by message type.
 * Detect RadioHead framing, log RSSI/SNR, and reject non-JSON payloads.
 * Route ACKs, node heartbeats, mailbox commands, mesh commands, and
 * ordinary node messages to their existing handlers or MQTT topics.
 */
void receiveLoRa() {
  if (otaInProgress || !radioReady) return;

  uint8_t raw[256] = {0};
  int16_t result = radio.receive(raw, sizeof(raw) - 1, LORA_RX_TIMEOUT_MS);
  if (result == RADIOLIB_ERR_RX_TIMEOUT) return;
  if (result != RADIOLIB_ERR_NONE) {
    debug("[RX] Error: " + String(result));
    return;
  }

  size_t rawLen = radio.getPacketLength();
  if (rawLen == 0 || rawLen >= sizeof(raw)) {
    debug("[RX] Invalid packet length: " + String(rawLen));
    return;
  }
  debug("[RX] Raw length: " + String(rawLen));

  // Hex dump helps diagnose framing differences and binary packets.
  String hex;
  for (size_t i = 0; i < rawLen; ++i) {
    char buf[5];
    snprintf(buf, sizeof(buf), "%02X ", raw[i]);
    hex += buf;
  }
  debug("[RX] HEX: " + hex);

  float rssi = radio.getRSSI();
  float snr = radio.getSNR();
  debug("[RX] RSSI: " + String(rssi) + " SNR: " + String(snr));

  // RadioHead mailbox frames begin with four additional header bytes.
  bool radioHeadMailbox = rawLen >= 5 &&
                          raw[0] == 0xFF && raw[1] == 0xFF &&
                          raw[2] == 0x00 && raw[3] == 0x00;
  size_t jsonOffset = radioHeadMailbox ? 4 : 0;
  while (jsonOffset < rawLen &&
         (raw[jsonOffset] == ' ' || raw[jsonOffset] == '\r' ||
          raw[jsonOffset] == '\n' || raw[jsonOffset] == '\t')) {
    ++jsonOffset;
  }

  if (jsonOffset >= rawLen || raw[jsonOffset] != '{') {
    String binaryHex;
    for (size_t i = 0; i < rawLen; ++i) {
      char buf[3];
      snprintf(buf, sizeof(buf), "%02X", raw[i]);
      binaryHex += buf;
    }
    logRadioEvent("RX", binaryHex, rssi, snr, "Binary packet HEX");
    debug("[RX] Binary packet ignored");
    return;
  }

  size_t jsonLen = rawLen - jsonOffset;
  if (jsonLen == 0 || jsonLen > MAX_LORA_PACKET) {
    debug("[RX] Empty or oversized packet");
    return;
  }
  raw[rawLen] = 0;
  String packet;
  packet.reserve(jsonLen);
  for (size_t i = jsonOffset; i < rawLen; ++i) packet += (char)raw[i];
  if (radioHeadMailbox) debug("[MAILBOX] RadioHead header removed");
  debug("[RX] " + packet);

  int rxEntry = logRadioEvent("RX", packet, rssi, snr,
                              radioHeadMailbox ? "RadioHead frame" : "LoRa JSON");
  JsonDocument doc;
  if (deserializeJson(doc, packet)) {
    debug("[RX] Invalid JSON");
    setDetail(rxEntry, "Invalid JSON");
    return;
  }

  // ACKs have priority over ordinary message routing.
  const char* type = doc["type"];
  if (type && !strcmp(type, "ack")) {
    processAck(doc, packet, rxEntry);
    return;
  }

  // Node-status heartbeat (distinct from mailbox cmd="heartbeat").
  if (type && !strcmp(type, "heartbeat")) {
    const char* node = doc["node"];
    const char* status = doc["status"];
    if (!validNodeName(node) || !status || strcmp(status, "online")) return;
    String topic = String(TOPIC_RX_PREFIX) + node;
    bool ok = mqtt.connected() && mqtt.publish(topic.c_str(), packet.c_str(), false);
    setMqttStatus(rxEntry, ok ? "published" : "failed/offline");
    return;
  }

  // Commands for the mailbox are processed here; other mesh commands are not.
  if (doc["cmd"].is<const char*>()) {
    const char* destination = doc["to"];
    const char* origin = doc["origin"];
    if (destination && origin && !strcmp(destination, "bridge") &&
        !strcmp(origin, "mailbox")) {
      processMailboxMessage(doc, radioHeadMailbox, rxEntry);
      return;
    }
    if (!validNodeName(destination)) return;
    debug("[MESH] Command ignored by bridge; destination: " + String(destination));
    setDetail(rxEntry, "Mesh command ignored");
    return;
  }

  // Forward ordinary node messages under their sender's MQTT topic.
  const char* node = doc["from"];
  if (!validNodeName(node)) return;
  String topic = String(TOPIC_RX_PREFIX) + node;
  bool ok = mqtt.connected() && mqtt.publish(topic.c_str(), packet.c_str(), false);
  setMqttStatus(rxEntry, ok ? "published" : "failed/offline");
}

// ============================================================================
// Arduino startup and main loop
// ============================================================================

/**
 * Initialize serial diagnostics, Wi-Fi, NTP, OTA, MQTT, and the SX1276 radio.
 * Configure 868.4 MHz, BW 125 kHz, SF7, CR 4/5, and sync word 0x12.
 * Start the web monitor after successful radio initialization.
 */
void setup() {
  Serial.begin(115200);
  delay(1500);
  debug("LoRaBridge + mailbox + web monitor");
  setupWiFi();
  setupNTP();
  setup_OTA();

  mqtt.setServer(MQTT_SERVER, MQTT_PORT);
  mqtt.setCallback(mqttCallback);
  mqtt.setBufferSize(512);
  mqtt.setKeepAlive(30);

  config.frequency = RADIOLIB_UNIT_KILO(868400);
  config.bandwidth = RADIOLIB_UNIT_KILO(125);
  config.spreadingFactor = 7;
  config.codingRate = 5;
  config.syncWord = 0x12;
  config.power = 20;
  config.preambleLength = 8;

  int16_t result = radio.begin(config);
  debug("Radio begin: " + String(result));
  if (result == RADIOLIB_ERR_NONE) {
    radioReady = true;
  } else {
    debug("FATAL: LoRa initialization failed");
    while (true) {
      ArduinoOTA.handle();
      delay(10);
    }
  }
  setupWeb();
  debug("LoRaBridge ready");
}

/**
 * Keep OTA, Wi-Fi, MQTT, and HTTP services responsive while polling LoRa.
 * Process queued transmissions after receiving, so incoming ACKs can cancel
 * retries before another command is transmitted.
 */
void loop() {
  ArduinoOTA.handle();
  if (otaInProgress) return;
  maintainWiFi();
  connectMQTT();
  if (mqtt.connected()) mqtt.loop();
  server.handleClient();
  receiveLoRa();
  processPendingCommand();
  server.handleClient();
  ArduinoOTA.handle();
}
