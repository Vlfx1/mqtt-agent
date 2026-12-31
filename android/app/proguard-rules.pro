# Keep Paho MQTTv5 client and companion models intact if minify is enabled in future release builds.
-keep class org.eclipse.paho.mqttv5.** { *; }
-dontwarn org.eclipse.paho.mqttv5.**
