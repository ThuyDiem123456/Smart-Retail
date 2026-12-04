#include <Arduino.h>
#include <Wire.h>
#include <LiquidCrystal_I2C.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <stdlib.h>  // strtol dung de kiem tra SET MAX
#include <string.h>
#include <Preferences.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <freertos/queue.h>

// PIN CONFIG
#define TRIG_A 5
#define ECHO_A 18

#define TRIG_B 17
#define ECHO_B 16

#define LED_GREEN 25
#define LED_RED 26
#define BUZZER 27
#define BUZZER_CHANNEL 0

// SYSTEM CONFIG
const float THRESHOLD = 10.0;  // Mo hinh mini: phat hien trong pham vi 10 cm.
int maxCapacity = 3;  // THUY - WEEK 6: co the thay doi tu Dashboard
const int MIN_CAPACITY = 1;
const int MAX_CAPACITY_LIMIT = 99;

// Nếu sensor thứ hai không xuất hiện trong 8 giây thì hủy lượt
const unsigned long TIMEOUT = 8000;

//  WIFI + MQTT
#ifdef WOKWI_SIMULATOR
const char* WIFI_SSID = "Wokwi-GUEST";
const char* WIFI_PASSWORD = "";
#else
#if __has_include("wifi_config.h")
#include "wifi_config.h"
#else
const char* WIFI_SSID = "";
const char* WIFI_PASSWORD = "";
#endif
#endif

#ifdef WOKWI_SIMULATOR
#define MQTT_TOPIC_PREFIX "group12/wokwi"
#else
#define MQTT_TOPIC_PREFIX "group12"
#endif

const char* MQTT_BROKER = "broker.hivemq.com";
const int MQTT_PORT = 1883;

// MQTT Topics 
const char* TOPIC_CURRENT = MQTT_TOPIC_PREFIX "/occupancy/current";
const char* TOPIC_IN = MQTT_TOPIC_PREFIX "/occupancy/in";
const char* TOPIC_OUT = MQTT_TOPIC_PREFIX "/occupancy/out";
const char* TOPIC_STATUS = MQTT_TOPIC_PREFIX "/status";
const char* TOPIC_RESET = MQTT_TOPIC_PREFIX "/control/reset";

//  MQTT OUTPUT INTEGRATION

//  Publish trạng thái Output: NORMAL / ALERT
const char* TOPIC_OUTPUT_STATUS = MQTT_TOPIC_PREFIX "/output/status";

//  Publish giới hạn số người tối đa
const char* TOPIC_MAX_CAPACITY = MQTT_TOPIC_PREFIX "/occupancy/max";

//  Publish ACK sau khi xử lý RESET thành công
const char* TOPIC_RESET_ACK = MQTT_TOPIC_PREFIX "/control/reset/ack";

// ==================== THUY - WEEK 6 ====================
// Dashboard gui gioi han moi xuong ESP32
const char* TOPIC_SET_MAX = MQTT_TOPIC_PREFIX "/control/max";
// ESP32 gui phan hoi xac nhan
const char* TOPIC_SET_MAX_ACK = MQTT_TOPIC_PREFIX "/control/max/ack";
// =======================================================

// ==================== THUY - WEEK 5 ====================
// Snapshot JSON để Middleware/Node-RED nhận một gói trạng thái đầy đủ
const char* TOPIC_MIDDLEWARE_STATE = MQTT_TOPIC_PREFIX "/middleware/state";

// Báo lỗi payload / publish để Middleware dễ debug
const char* TOPIC_MIDDLEWARE_ERROR = MQTT_TOPIC_PREFIX "/middleware/error";

// Giới hạn payload command để tránh dữ liệu bất thường
const unsigned int MAX_COMMAND_LENGTH = 32;
// =======================================================

// NETWORK RETRY
const unsigned long WIFI_RETRY_INTERVAL = 20000;
const unsigned long MQTT_RETRY_INTERVAL = 5000;

WiFiClient espClient;
PubSubClient mqttClient(espClient);


unsigned long lastWiFiRetry = 0;
unsigned long lastMQTTRetry = 0;

// LCD
LiquidCrystal_I2C lcd(0x27, 16, 2);

// COUNTER
int countIn = 0;
int countOut = 0;
int currentPeople = 0;

// STATE MACHINE
enum State {
  IDLE,
  WAIT_B,
  WAIT_A,
  WAIT_CLEAR
};

State state = WAIT_CLEAR;  // Khoi dong an toan: cho ca hai sensor CLEAR
unsigned long stateStartTime = 0;

// NVS: luu IN, OUT, MAX trong mot ban ghi. CURRENT = IN - OUT.
// Chi ghi khi co luot khach hop le hoac lenh SET MAX/RESET hop le.
Preferences preferences;
bool storageReady = false;
struct StoredState {
  int32_t in;
  int32_t out;
  int32_t max;
};

bool restoreState() {
  storageReady = preferences.begin("smartretail", false);
  if (!storageReady) {
    Serial.println("[NVS] OPEN_FAILED; using defaults");
    return false;
  }
  if (!preferences.isKey("state")) {
    Serial.println("[NVS] No saved state; using defaults");
    return true;
  }
  StoredState saved{};
  if (preferences.getBytesLength("state") != sizeof(saved) ||
      preferences.getBytes("state", &saved, sizeof(saved)) != sizeof(saved) ||
      saved.in < 0 || saved.out < 0 || saved.out > saved.in ||
      saved.max < MIN_CAPACITY || saved.max > MAX_CAPACITY_LIMIT) {
    Serial.println("[NVS] INVALID_STATE; using defaults");
    return false;
  }
  countIn = saved.in;
  countOut = saved.out;
  currentPeople = countIn - countOut;
  maxCapacity = saved.max;
  Serial.println("[NVS] State restored");
  return true;
}

bool saveState() {
  StoredState saved{countIn, countOut, maxCapacity};
  if (!storageReady ||
      preferences.putBytes("state", &saved, sizeof(saved)) != sizeof(saved)) {
    Serial.println("[NVS] SAVE_FAILED; state only in RAM");
    return false;
  }
  Serial.println("[NVS] State saved");
  return true;
}

// Tach network sang task rieng: chi task do duoc goi WiFi/MQTT.
// loop() so huu bo dem, FSM, LCD, LED, buzzer va NVS.
// Hai task trao doi ban sao du lieu (queue), khong chia se String/bien dem.
struct StateSnapshot {
  int in;
  int out;
  int current;
  int max;
  uint32_t revision;
};
struct NetworkCommand {
  bool isReset;
  uint32_t session;
  char payload[MAX_COMMAND_LENGTH + 1];
};
struct NetworkEvent {
  StateSnapshot snapshot;
  const char* ackTopic;
  const char* ack;
  const char* error;
  uint32_t session;
};
QueueHandle_t commandQueue = nullptr;
QueueHandle_t eventQueue = nullptr;
QueueHandle_t latestStateQueue = nullptr;  // mailbox luon giu snapshot moi nhat
uint32_t stateRevision = 0;              // chi loop/setup ghi
uint32_t networkSession = 0;              // chi network task ghi
uint32_t publishedRevision = 0;           // chi network task ghi
bool publishedState = false;              // chi network task ghi

// Khong cho loop cho network. Neu queue day, mailbox van giu trang thai moi.
void queueState(const char* ackTopic = nullptr, const char* ack = nullptr,
                const char* error = nullptr, uint32_t session = 0) {
  StateSnapshot snapshot{countIn, countOut, currentPeople, maxCapacity,
                         ++stateRevision};
  if (latestStateQueue) xQueueOverwrite(latestStateQueue, &snapshot);
  NetworkEvent event{snapshot, ackTopic, ack, error, session};
  if (eventQueue && xQueueSend(eventQueue, &event, 0) != pdTRUE) {
    Serial.println("[NET] Event queue full; latest state retained locally");
    if (ack) Serial.println("[NET] ACK dropped; command may need verification");
  }
  if (error) {
    Serial.print("[W5][ERROR] ");
    Serial.println(error);
  }
}

// READ HC-SR04
float readDistance(int trigPin, int echoPin) {
  digitalWrite(trigPin, LOW);
  delayMicroseconds(2);

  digitalWrite(trigPin, HIGH);
  delayMicroseconds(10);

  digitalWrite(trigPin, LOW);

  long duration = pulseIn(echoPin, HIGH, 30000);

  if (duration == 0) {
    return 400;
  }

  return duration * 0.0343 / 2.0;
}

// LCD HELPER
void printLCDLine(int row, String text) {
  while (text.length() < 16) {
    text += " ";
  }

  if (text.length() > 16) {
    text = text.substring(0, 16);
  }

  lcd.setCursor(0, row);
  lcd.print(text);
}

//  OUTPUT
void updateLCD() {
  printLCDLine(
    0,
    "IN:" + String(countIn) +
    " OUT:" + String(countOut)
  );

  if (currentPeople > maxCapacity) {
    printLCDLine(
      1,
      "CUR:" + String(currentPeople) +
      "/" + String(maxCapacity) +
      " ALERT"
    );
  } else {
    printLCDLine(
      1,
      "CUR:" + String(currentPeople) +
      "/" + String(maxCapacity) +
      " NORMAL"
    );
  }
}

void updateLED() {
  if (currentPeople > maxCapacity) {
    // Vượt giới hạn -> cảnh báo
    digitalWrite(LED_GREEN, LOW);
    digitalWrite(LED_RED, HIGH);
  } else {
    // Bình thường
    digitalWrite(LED_GREEN, HIGH);
    digitalWrite(LED_RED, LOW);
  }
}

void updateBuzzer() {
  if (currentPeople > maxCapacity) {
    // ALERT -> buzzer kêu 1000 Hz
    ledcWriteTone(BUZZER_CHANNEL, 1000);
  } else {
    // NORMAL -> tắt buzzer
    ledcWriteTone(BUZZER_CHANNEL, 0);
  }
}

// UPDATE TOÀN BỘ OUTPUT (local, khong goi MQTT trong loop)
void updateOutput() {
  updateLCD();
  updateLED();
  updateBuzzer();
}

// PRINT RESULT
void printCount() {
  Serial.print("IN: ");
  Serial.print(countIn);

  Serial.print(" | OUT: ");
  Serial.print(countOut);

  Serial.print(" | CURRENT: ");
  Serial.print(currentPeople);

  Serial.print(" | MAX: ");
  Serial.println(maxCapacity);
}

// MQTT HELPERS - chi network task su dung mqttClient sau setup.
void publishMiddlewareError(const char* errorMessage) {
  if (mqttClient.connected()) {
    mqttClient.publish(TOPIC_MIDDLEWARE_ERROR, errorMessage, false);
  }
  Serial.print("[W5][ERROR] ");
  Serial.println(errorMessage);
}

bool publishSnapshot(const StateSnapshot& snapshot) {
  if (!mqttClient.connected()) return false;
  const char* output = snapshot.current > snapshot.max ? "ALERT" : "NORMAL";
  String inValue = String(snapshot.in);
  String outValue = String(snapshot.out);
  String currentValue = String(snapshot.current);
  String maxValue = String(snapshot.max);
  String payload = "{";
  payload += "\"in\":" + inValue + ",";
  payload += "\"out\":" + outValue + ",";
  payload += "\"current\":" + currentValue + ",";
  payload += "\"max\":" + maxValue + ",";
  payload += "\"output\":\"" + String(output) + "\",";
  payload += "\"device\":\"online\"}";

  // Giu nguyen topic, payload, retain; snapshot duoc lay tu cung mot ban sao.
  bool okIn = mqttClient.publish(TOPIC_IN, inValue.c_str(), true);
  bool okOut = mqttClient.publish(TOPIC_OUT, outValue.c_str(), true);
  bool okCurrent = mqttClient.publish(TOPIC_CURRENT, currentValue.c_str(), true);
  bool okMax = mqttClient.publish(TOPIC_MAX_CAPACITY, maxValue.c_str(), true);
  bool okOutput = mqttClient.publish(TOPIC_OUTPUT_STATUS, output, true);
  bool okState = mqttClient.publish(TOPIC_MIDDLEWARE_STATE, payload.c_str(), true);
  if (okIn && okOut && okCurrent && okMax && okOutput && okState) {
    publishedRevision = snapshot.revision;
    publishedState = true;
    Serial.print("[W5] Middleware state -> ");
    Serial.println(payload);
    return true;
  }
  publishMiddlewareError("PUBLISH_MIDDLEWARE_STATE_FAILED");
  return false;
}

bool isNewSnapshot(const StateSnapshot& snapshot) {
  return !publishedState || (int32_t)(snapshot.revision - publishedRevision) > 0;
}

bool publishLatestState() {
  StateSnapshot snapshot{};
  if (!latestStateQueue || xQueuePeek(latestStateQueue, &snapshot, 0) != pdTRUE) {
    return false;
  }
  return !isNewSnapshot(snapshot) || publishSnapshot(snapshot);
}

// MQTT CALLBACK: chi kiem tra va dua lenh vao queue; khong sua bo dem/FSM.
void mqttCallback(char* topic, byte* payload, unsigned int length) {
  const bool isReset = strcmp(topic, TOPIC_RESET) == 0;
  if (!isReset && strcmp(topic, TOPIC_SET_MAX) != 0) return;
  const char* ackTopic = isReset ? TOPIC_RESET_ACK : TOPIC_SET_MAX_ACK;
  if (length == 0 || length > MAX_COMMAND_LENGTH) {
    mqttClient.publish(ackTopic, length == 0
      ? (isReset ? "RESET_INVALID_EMPTY" : "MAX_INVALID_EMPTY")
      : (isReset ? "RESET_INVALID_LENGTH" : "MAX_INVALID_LENGTH"), false);
    publishMiddlewareError(length == 0 ? "COMMAND_EMPTY_PAYLOAD"
                                      : "COMMAND_PAYLOAD_TOO_LONG");
    return;
  }
  // Khong chap nhan ky tu NUL nam giua payload.
  if (memchr(payload, '\0', length)) {
    mqttClient.publish(ackTopic, isReset ? "RESET_INVALID_PAYLOAD" : "MAX_INVALID", false);
    publishMiddlewareError(isReset ? "RESET_INVALID_PAYLOAD" : "SET_MAX_INVALID");
    return;
  }
  NetworkCommand command{};
  command.isReset = isReset;
  command.session = networkSession;
  memcpy(command.payload, payload, length);
  command.payload[length] = '\0';
  if (!commandQueue || xQueueSend(commandQueue, &command, 0) != pdTRUE) {
    mqttClient.publish(ackTopic, isReset ? "RESET_BUSY" : "MAX_BUSY", false);
    publishMiddlewareError("COMMAND_QUEUE_FULL");
  }
}

// Xu ly lenh trong loop, cung task voi state machine (tranh race condition).
void processCommand(const NetworkCommand& command) {
  String message = String(command.payload);
  message.trim();
  Serial.print("[MQTT] Received ");
  Serial.print(command.isReset ? TOPIC_RESET : TOPIC_SET_MAX);
  Serial.print(" -> ");
  Serial.println(message);
  if (command.isReset) {
    if (!message.equalsIgnoreCase("RESET")) {
      queueState(TOPIC_RESET_ACK, "RESET_INVALID_PAYLOAD", "RESET_INVALID_PAYLOAD", command.session);
      return;
    }
    countIn = 0;
    countOut = 0;
    currentPeople = 0;
    // RESET chi xoa bo dem, giu MAX, cho ca hai sensor CLEAR.
    state = WAIT_CLEAR;
    stateStartTime = 0;
    Serial.println("[MQTT] COUNTER RESET");
    updateOutput();
    bool saved = saveState();
    printCount();
    queueState(TOPIC_RESET_ACK, saved ? "RESET_OK" : "RESET_STORAGE_ERROR",
               saved ? nullptr : "NVS_SAVE_FAILED", command.session);
    return;
  }

  char* endPtr = nullptr;
  const char* value = message.c_str();
  long newMax = strtol(value, &endPtr, 10);
  bool isInteger = endPtr != value && *endPtr == '\0';
  if (!isInteger || newMax < MIN_CAPACITY || newMax > MAX_CAPACITY_LIMIT) {
    Serial.print("[W6] SET MAX rejected: ");
    Serial.println(message);
    queueState(TOPIC_SET_MAX_ACK, "MAX_INVALID", "SET_MAX_INVALID", command.session);
    return;
  }
  maxCapacity = (int)newMax;
  Serial.print("[W6] SET MAX -> ");
  Serial.println(maxCapacity);
  updateOutput();
  bool saved = saveState();
  queueState(TOPIC_SET_MAX_ACK, saved ? "MAX_OK" : "MAX_STORAGE_ERROR",
             saved ? nullptr : "NVS_SAVE_FAILED", command.session);
}

// WIFI
void startWiFi() {
  if (WIFI_SSID[0] == '\0') {
    Serial.println("[WiFi] Configure include/wifi_config.h to enable MQTT");
    return;
  }
  if (WiFi.status() == WL_CONNECTED) {
    return;
  }

  Serial.print("[WiFi] Connecting to ");
  Serial.println(WIFI_SSID);

  WiFi.mode(WIFI_STA);
  WiFi.onEvent([](WiFiEvent_t, WiFiEventInfo_t info) {
    Serial.printf("[WiFi] Disconnected, reason=%u\n",
                  static_cast<unsigned>(info.wifi_sta_disconnected.reason));
  }, ARDUINO_EVENT_WIFI_STA_DISCONNECTED);
  WiFi.setAutoReconnect(true);
  lastWiFiRetry = millis();
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
}

void tryWiFiReconnect() {
  if (WIFI_SSID[0] == '\0') {
    return;
  }
  if (WiFi.status() == WL_CONNECTED) {
    return;
  }

  if (millis() - lastWiFiRetry < WIFI_RETRY_INTERVAL) {
    return;
  }

  lastWiFiRetry = millis();

  Serial.println("[WiFi] Reconnecting...");
  WiFi.reconnect();
}

// MQTT RECONNECT
void tryMQTTReconnect() {
  if (WiFi.status() != WL_CONNECTED) {
    return;
  }

  if (mqttClient.connected()) {
    return;
  }

  if (millis() - lastMQTTRetry < MQTT_RETRY_INTERVAL) {
    return;
  }

  lastMQTTRetry = millis();

  // Client ID theo MAC để tránh trùng khi nhiều nhóm cùng dùng public broker
  uint64_t chipId = ESP.getEfuseMac();

  String clientId =
    MQTT_TOPIC_PREFIX "-smartretail-" +
    String((uint32_t)(chipId & 0xFFFFFFFF), HEX);

  Serial.print("[MQTT] Connecting to ");
  Serial.print(MQTT_BROKER);
  Serial.print(":");
  Serial.println(MQTT_PORT);

  if (
    mqttClient.connect(
      clientId.c_str(),
      TOPIC_STATUS,
      0,
      true,
      "offline"
    )
  ) {
    Serial.println("[MQTT] Connected");

    // THUY - WEEK 6: subscribe ca RESET va SET MAX
    bool subscribedReset = mqttClient.subscribe(TOPIC_RESET);
    bool subscribedMax = mqttClient.subscribe(TOPIC_SET_MAX);

    if (subscribedReset) {
      Serial.println("[W6] Subscribed control/reset");
    } else {
      Serial.println("[W6] Subscribe control/reset FAILED");
      publishMiddlewareError("SUBSCRIBE_RESET_FAILED");
    }

    if (subscribedMax) {
      Serial.println("[W6] Subscribed control/max");
    } else {
      Serial.println("[W6] Subscribe control/max FAILED");
      publishMiddlewareError("SUBSCRIBE_SET_MAX_FAILED");
    }

    // Retry the MQTT session if either control subscription fails.
    if (!subscribedReset || !subscribedMax) {
      mqttClient.publish(TOPIC_STATUS, "offline", true);
      mqttClient.disconnect();
      return;
    }

    // Bao online chi khi da san sang nhan ca hai lenh dieu khien.
    if (!mqttClient.publish(TOPIC_STATUS, "online", true)) {
      mqttClient.disconnect();
      return;
    }

    // Moi phien MQTT dong bo snapshot moi nhat (khong phat lai dem cu).
    ++networkSession;
    publishedState = false;
    publishLatestState();
  } else {
    Serial.print("[MQTT] Connect failed, state=");
    Serial.println(mqttClient.state());
  }
}

// MAINTAIN NETWORK
void maintainNetwork() {
  static bool wifiPrinted = false;
  if (WiFi.status() == WL_CONNECTED) {
    if (!wifiPrinted) {
      Serial.print("[WiFi] Connected, IP: ");
      Serial.println(WiFi.localIP());
      wifiPrinted = true;
      lastWiFiRetry = millis();
    }

    tryMQTTReconnect();

    if (mqttClient.connected()) {
      mqttClient.loop();
    }
  } else {
    wifiPrinted = false;
    // Dong TCP cu, buoc MQTT dang ky lai sau khi Wi-Fi phuc hoi.
    if (espClient.connected()) espClient.stop();
    tryWiFiReconnect();
  }
}

void networkTask(void* parameter) {
  (void)parameter;
  startWiFi();
  for (;;) {
    maintainNetwork();  // co the cho DNS/TCP/CONNACK, nhung khong block loop()
    NetworkEvent event{};
    // Gioi han so event moi vong de MQTT loop van duoc xu ly thuong xuyen.
    for (int i = 0; i < 8 && xQueueReceive(eventQueue, &event, 0) == pdTRUE; ++i) {
      if (mqttClient.connected()) {
        // Khong phat lai snapshot cu sau reconnect; giu thu tu khi online.
        bool stateOK = !isNewSnapshot(event.snapshot) || publishSnapshot(event.snapshot);
        if (event.error) publishMiddlewareError(event.error);
        if (event.ack && event.session == networkSession) {
          // ACK chi gui khi trang thai da duoc publish (hoac moi hon da publish).
          if (stateOK && mqttClient.publish(event.ackTopic, event.ack, false)) {
            Serial.print("[MQTT] ACK: ");
            Serial.println(event.ack);
          } else {
            Serial.println("[NET] ACK not sent; verify state after reconnect");
          }
        }
      }
      // Mat mang: khong replay event/ACK cu. Mailbox van giu tong dem moi nhat.
    }
    // Bu snapshot neu queue tran; chi gui khi backlog da xu ly xong.
    if (mqttClient.connected() && uxQueueMessagesWaiting(eventQueue) == 0) {
      publishLatestState();
    }
    vTaskDelay(pdMS_TO_TICKS(20));
  }
}

// SETUP
void setup() {
  Serial.begin(115200);

  mqttClient.setServer(MQTT_BROKER, MQTT_PORT);
  mqttClient.setCallback(mqttCallback);

  // THUY - WEEK 5: đủ chỗ cho payload JSON của Middleware
  mqttClient.setBufferSize(512);
  mqttClient.setSocketTimeout(3);  // gioi han cho MQTT, task rieng van co the cho TCP

  bool restored = restoreState();
  commandQueue = xQueueCreate(8, sizeof(NetworkCommand));
  eventQueue = xQueueCreate(32, sizeof(NetworkEvent));
  latestStateQueue = xQueueCreate(1, sizeof(StateSnapshot));

  pinMode(TRIG_A, OUTPUT);
  pinMode(ECHO_A, INPUT);

  pinMode(TRIG_B, OUTPUT);
  pinMode(ECHO_B, INPUT);

  pinMode(LED_GREEN, OUTPUT);
  pinMode(LED_RED, OUTPUT);
  pinMode(BUZZER, OUTPUT);

  ledcSetup(BUZZER_CHANNEL, 1000, 8);
  ledcAttachPin(BUZZER, BUZZER_CHANNEL);

  Wire.begin(21, 22);

  lcd.init();
  lcd.backlight();

  printLCDLine(0, "GROUP 12");
  printLCDLine(1, "SYSTEM START");

  delay(1000);

  updateOutput();
  queueState(nullptr, nullptr, restored ? nullptr : "NVS_RESTORE_FAILED");
  printCount();
  // ESP32 DevKit dual-core: Arduino loop tren core 1, network tren core 0.
  if (!commandQueue || !eventQueue || !latestStateQueue ||
      xTaskCreatePinnedToCore(networkTask, "retail-net", 8192, nullptr,
                              1, nullptr, 0) != pdPASS) {
    Serial.println("[NET] Task/queue init failed; local counting only");
  }

  Serial.println("========================");
  Serial.println("SYSTEM READY");
  Serial.println("A -> B = IN");
  Serial.println("B -> A = OUT");
  Serial.println("========================");
}

// LOOP
void loop() {


  // Chi xu ly toi da mot lenh moi vong, network task khong cham vao FSM.
  NetworkCommand command{};
  if (commandQueue && xQueueReceive(commandQueue, &command, 0) == pdTRUE) {
    processCommand(command);
  }

  // Đọc Sensor A trước
  float distanceA = readDistance(TRIG_A, ECHO_A);

  // Hai HC-SR04 không trigger sát nhau
  delay(30);

  // Đọc Sensor B
  float distanceB = readDistance(TRIG_B, ECHO_B);

  bool detectedA = distanceA <= THRESHOLD;
  bool detectedB = distanceB <= THRESHOLD;

  // STATE MACHINE
  switch (state) {
    // Chưa có người
    case IDLE:

      // Nếu cả hai cùng DETECTED ngay từ đầu
      // không xác định được hướng -> bỏ lượt
      if (detectedA && detectedB) {
        Serial.println(
          "A + B detected together -> ignore"
        );

        state = WAIT_CLEAR;
      }

      // A trước -> có khả năng là IN
      else if (detectedA) {
        Serial.println(
          "Sensor A detected -> waiting for B"
        );

        state = WAIT_B;
        stateStartTime = millis();
      }

      // B trước -> có khả năng là OUT
      else if (detectedB) {
        Serial.println(
          "Sensor B detected -> waiting for A"
        );

        state = WAIT_A;
        stateStartTime = millis();
      }

      break;

    // A trước -> chờ B trong TIMEOUT; A có thể đã nhả trước khi B phát hiện.
    case WAIT_B:
      if (millis() - stateStartTime >= TIMEOUT) {
        Serial.println("WAIT B timeout -> CANCEL");
        state = WAIT_CLEAR;
      } else if (detectedB) {
        countIn++;
        currentPeople++;
        state = WAIT_CLEAR;
        Serial.println("================");
        Serial.println("A -> B : IN");
        printCount();
        Serial.println("================");
        updateOutput();
        bool saved = saveState();
        queueState(nullptr, nullptr, saved ? nullptr : "NVS_SAVE_FAILED");
      }
      break;

    // B trước -> chờ A trong TIMEOUT; B có thể đã nhả trước khi A phát hiện.
    case WAIT_A:
      if (millis() - stateStartTime >= TIMEOUT) {
        Serial.println("WAIT A timeout -> CANCEL");
        state = WAIT_CLEAR;
      } else if (detectedA) {
        state = WAIT_CLEAR;
        // Chi cho OUT neu dang co nguoi ben trong.
        if (currentPeople > 0) {
          countOut++;
          currentPeople--;
          Serial.println("================");
          Serial.println("B -> A : OUT");
          printCount();
          Serial.println("================");
          updateOutput();
          bool saved = saveState();
          queueState(nullptr, nullptr, saved ? nullptr : "NVS_SAVE_FAILED");
        } else {
          Serial.println("OUT ignored: CURRENT already 0");
        }
      }
      break;

    // Đã xử lý xong -> chờ cả hai sensor CLEAR
    case WAIT_CLEAR:

      if (!detectedA && !detectedB) {
        Serial.println(
          "A + B CLEAR -> READY"
        );

        state = IDLE;
      }

      break;
  }

  delay(50);
}
