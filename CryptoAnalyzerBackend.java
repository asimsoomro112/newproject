//new update
package com.example;// CryptoAnalyzerBackend.java
// This Java application serves the frontend HTML, fetches Binance klines,
// performs calculations for indicators, infers price action concepts,
// and streams data to the frontend via Server-Sent Events (SSE).
// Now supports dynamic user-defined Order Block (OB) from the frontend
// and integrates with Google Gemini API for AI insights.
// Added Firebase Authentication and Firestore for user management and subscriptions.
// Implemented 3-day Pro trial logic based on Firebase/Firestore.
// FIXED: java.lang.ClassCastException in fetchKlines (openTime type mismatch)
// FIXED: SLF4J No SLF4J providers were found (by adding logback dependency in pom.xml)
// LOMBOK ANNOTATIONS REMOVED - MANUAL GETTERS/SETTERS/CONSTRUCTORS ADDED (as per previous step for testing)
// FIXED: "response headers not sent yet" error in SSE handler.
// FIXED: ClassCastException (Integer to Double) in UpdateObHandler.
// FIXED: ConcurrentModificationException in fetchAndAnalyzeKlineData by iterating safely.
// ENHANCED: Altcoin Scanner logic to incorporate detailed trade setup criteria.
// DEBUGGED: Added comprehensive logging for AI API calls.
// ADJUSTED: Reduced volume filter threshold in AltcoinScannerHandler to allow more coins through.
// NOTE: Frontend (HTML) design remains untouched as per user's preference. All functional changes are in backend.

import com.google.cloud.firestore.*;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant; // For precise timestamp handling
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.Collections;
import java.util.Map;
import java.util.HashMap;
import java.util.Set;
import java.util.HashSet;
import java.util.Timer;
import java.util.TimerTask;
import java.util.Random;
import java.util.Comparator;

// Jackson for JSON processing
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.JsonNode; // For easier parsing of nested JSON

// Firebase Admin SDK Imports
import com.google.auth.oauth2.GoogleCredentials;
import com.google.firebase.FirebaseApp;
import com.google.firebase.FirebaseOptions;
import com.google.firebase.auth.FirebaseAuth;
import com.google.firebase.auth.FirebaseAuthException;
import com.google.firebase.auth.FirebaseToken;
import com.google.firebase.auth.UserRecord;
import com.google.firebase.cloud.FirestoreClient;
import com.google.api.core.ApiFuture;

// SLF4J logging
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CryptoAnalyzerBackend {

    // Use SLF4J Logger
    private static final Logger logger = LoggerFactory.getLogger(CryptoAnalyzerBackend.class);

    private static final String BINANCE_API_URL = "https://api.binance.com/api/v3/klines";

    // --- Google Gemini API Configuration ---
    private static final String GEMINI_API_BASE_URL = "https://generativelanguage.googleapis.com/v1beta/models/";
    private static final String GEMINI_MODEL = "gemini-2.0-flash";
    // IMPORTANT: Replace "YOUR_GOOGLE_API_KEY_HERE" with your actual Google Cloud API Key
    // You can obtain one from the Google Cloud Console.
    // For Canvas environment, leave it as an empty string.
    private static final String GOOGLE_API_KEY = ""; // Canvas will provide this at runtime if empty
    // --- End Google Gemini API Configuration ---

    private static final ObjectMapper objectMapper = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT);
    private static final HttpClient httpClient = HttpClient.newHttpClient();

    private static List<Kline> klinesData = new ArrayList<>(); // Stores BTC klines

    private static double userDefinedObLower = 39000;
    private static double userDefinedObUpper = 39500;

    private static FirebaseAuth firebaseAuth;
    private static Firestore firestoreDb;
    // !!! IMPORTANT: Update this path to your Firebase service account key JSON file !!!
    // This file should typically be in src/main/resources in your Maven project.
    private static final String FIREBASE_SERVICE_ACCOUNT_PATH = "serviceAccountKey.json";

    public static void main(String[] args) throws IOException {
        // Initialize Firebase Admin SDK
        try {
            if (FirebaseApp.getApps().isEmpty()) {
                InputStream serviceAccount = CryptoAnalyzerBackend.class.getClassLoader().getResourceAsStream(FIREBASE_SERVICE_ACCOUNT_PATH);
                if (serviceAccount == null) {
                    logger.error("Firebase service account key not found at: {}. Please download your serviceAccountKey.json from Firebase Project Settings -> Service accounts, and place it in src/main/resources (or provide absolute path).", FIREBASE_SERVICE_ACCOUNT_PATH);
                    System.exit(1);
                }
                FirebaseOptions options = FirebaseOptions.builder()
                        .setCredentials(GoogleCredentials.fromStream(serviceAccount))
                        .build();
                FirebaseApp.initializeApp(options);
                logger.info("Firebase Admin SDK initialized successfully.");
            } else {
                logger.info("Firebase Admin SDK already initialized.");
            }
            firebaseAuth = FirebaseAuth.getInstance();
            firestoreDb = FirestoreClient.getFirestore();
            logger.info("Firestore initialized successfully.");
        } catch (Exception e) {
            logger.error("Error initializing Firebase: {}", e.getMessage(), e);
            System.exit(1);
        }


        HttpServer server = HttpServer.create(new InetSocketAddress(8080), 0);
        server.createContext("/", new FrontendHandler());
        server.createContext("/api/latest-kline", new LatestKlineHandler()); // New endpoint for polling
        server.createContext("/api/update-ob", new UpdateObHandler());
        server.createContext("/api/alert", new WebhookAlertHandler());
        server.createContext("/api/ai-insight", new AiInsightHandler());
        server.createContext("/api/ai-sentiment", new AiSentimentHandler());
        server.createContext("/api/ai-entry-exit", new AiEntryExitHandler());
        server.createContext("/api/scan-altcoins", new AltcoinScannerHandler());
        server.createContext("/api/signup", new SignupHandler());
        server.createContext("/api/login", new LoginHandler());
        server.createContext("/api/user-data", new UserDataHandler());

        server.setExecutor(Executors.newFixedThreadPool(10));
        server.start();
        logger.info("Server started on port 8080");

        // Schedule periodic fetching and analysis of BTC klines
        new Timer().scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                fetchAndAnalyzeKlineData("BTCUSDT"); // Still fetches BTC data
            }
        }, 0, 10000); // Every 10 seconds

        // Schedule periodic trial expiry check (optional, but good for backend consistency)
        new Timer().scheduleAtFixedRate(new TimerTask() {
            @Override
            public void run() {
                checkAndLogExpiredTrials();
            }
        }, 60000, 3600000); // Check every hour, starting after 1 minute
    }

    private static void sendResponse(HttpExchange exchange, int statusCode, String response) throws IOException {
        exchange.sendResponseHeaders(statusCode, response.getBytes(StandardCharsets.UTF_8).length);
        OutputStream os = exchange.getResponseBody();
        os.write(response.getBytes(StandardCharsets.UTF_8));
        os.close();
    }

    private static void sendJsonResponse(HttpExchange exchange, int statusCode, String jsonResponse) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        // Allow CORS for frontend
        exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        exchange.sendResponseHeaders(statusCode, jsonResponse.getBytes(StandardCharsets.UTF_8).length);
        OutputStream os = exchange.getResponseBody();
        os.write(jsonResponse.getBytes(StandardCharsets.UTF_8));
        os.close();
    }

    private static void sendErrorResponse(HttpExchange exchange, int statusCode, String message) throws IOException {
        String jsonResponse = String.format("{\"success\": false, \"error\": \"%s\"}", message);
        sendJsonResponse(exchange, statusCode, jsonResponse);
    }

    private static FirebaseToken validateFirebaseToken(HttpExchange exchange) throws IOException {
        String authHeader = exchange.getRequestHeaders().getFirst("Authorization");
        if (authHeader == null || !authHeader.startsWith("Bearer ")) {
            sendErrorResponse(exchange, 401, "Authorization token required.");
            return null;
        }
        String idToken = authHeader.substring(7);
        try {
            return firebaseAuth.verifyIdToken(idToken);
        } catch (FirebaseAuthException e) {
            logger.warn("Firebase Auth token validation failed: {}", e.getMessage());
            sendErrorResponse(exchange, 401, "Invalid or expired token: " + e.getMessage());
            return null;
        }
    }

    private static boolean isProUser(String uid) {
        try {
            DocumentReference docRef = firestoreDb.collection("users").document(uid);
            ApiFuture<DocumentSnapshot> future = docRef.get();
            DocumentSnapshot document = future.get();
            if (document.exists()) {
                // Check if they have already converted to Pro (paid subscription)
                if (Boolean.TRUE.equals(document.getBoolean("hasConvertedToPro"))) {
                    return true;
                }

                // If not converted, check trial status
                Long trialStartTime = document.getLong("trialStartTime");
                Integer trialDurationDays = document.getLong("trialDurationDays") != null ? document.getLong("trialDurationDays").intValue() : null;

                if (trialStartTime != null && trialDurationDays != null) {
                    long currentTime = Instant.now().toEpochMilli();
                    long trialExpiryTime = trialStartTime + (long) trialDurationDays * 24 * 60 * 60 * 1000; // milliseconds in a day
                    return currentTime <= trialExpiryTime;
                }
            }
        } catch (Exception e) {
            logger.error("Error fetching user pro status for UID {}: {}", uid, e.getMessage(), e);
        }
        return false; // Default to non-pro if any error occurs or data is missing
    }

    private static void checkAndLogExpiredTrials() {
        try {
            // This is a simplified check. In a real app, you'd use a more efficient query
            // e.g., query for users where hasConvertedToPro is false and trialStartTime + trialDurationDays < currentTime
            ApiFuture<com.google.cloud.firestore.QuerySnapshot> future = firestoreDb.collection("users").get();
            List<QueryDocumentSnapshot> documents = future.get().getDocuments();

            long currentTime = Instant.now().toEpochMilli();
            for (DocumentSnapshot doc : documents) {
                if (Boolean.FALSE.equals(doc.getBoolean("hasConvertedToPro"))) {
                    Long trialStartTime = doc.getLong("trialStartTime");
                    Integer trialDurationDays = doc.getLong("trialDurationDays") != null ? doc.getLong("trialDurationDays").intValue() : null;

                    if (trialStartTime != null && trialDurationDays != null) {
                        long trialExpiryTime = trialStartTime + (long) trialDurationDays * 24 * 60 * 60 * 1000;
                        if (currentTime > trialExpiryTime) {
                            logger.info("Trial expired for user UID: {}", doc.getId());
                            // Optionally, update Firestore document to set isProUser to false if you have that field directly
                            // or send an email notification.
                            // e.g., doc.getReference().update("isProUser", false);
                        }
                    }
                }
            }
        } catch (Exception e) {
            logger.error("Error checking for expired trials: {}", e.getMessage(), e);
        }
    }


    static class FrontendHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            String requestPath = exchange.getRequestURI().getPath();
            if ("/".equals(requestPath) || "/index.html".equals(requestPath)) {
                try (InputStream is = getClass().getClassLoader().getResourceAsStream("trading-bot-gui-java.html")) {
                    if (is != null) {
                        exchange.sendResponseHeaders(200, is.available());
                        OutputStream os = exchange.getResponseBody();
                        is.transferTo(os); // More efficient way to copy stream
                        os.close();
                    } else {
                        sendResponse(exchange, 404, "Frontend HTML not found.");
                    }
                }
            } else {
                sendResponse(exchange, 404, "Not Found");
            }
        }
    }

    // NEW: Handler for fetching the latest Kline data via HTTP GET
    static class LatestKlineHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("GET".equals(exchange.getRequestMethod())) {
                if (!klinesData.isEmpty()) {
                    Kline latestKlineWithAnalysis = klinesData.get(klinesData.size() - 1);
                    sendJsonResponse(exchange, 200, latestKlineWithAnalysis.toJson());
                    logger.debug("Sent latest kline data via /api/latest-kline: {}", latestKlineWithAnalysis.toJson());
                } else {
                    // Send a loading message if klines data is not yet available
                    String loadingMessage = "{\"message\": \"Waiting for market data...\"}";
                    sendJsonResponse(exchange, 200, loadingMessage);
                    logger.debug("Sent loading message via /api/latest-kline: {}", loadingMessage);
                }
            } else {
                sendErrorResponse(exchange, 405, "Method Not Allowed");
            }
        }
    }


    static class UpdateObHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("POST".equals(exchange.getRequestMethod())) {
                String requestBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                try {
                    Map<String, Object> requestMap = objectMapper.readValue(requestBody, Map.class);

                    Number lowerNum = (Number) requestMap.get("lower");
                    Number upperNum = (Number) requestMap.get("upper");

                    if (lowerNum != null && upperNum != null) {
                        double lower = lowerNum.doubleValue();
                        double upper = upperNum.doubleValue();

                        if (lower < upper) {
                            userDefinedObLower = lower;
                            userDefinedObUpper = upper;
                            logger.info("User-defined Order Block updated: Lower={}, Upper={}", userDefinedObLower, userDefinedObUpper);
                            sendJsonResponse(exchange, 200, "{\"success\": true, \"message\": \"Order Block updated.\"}");
                        } else {
                            sendErrorResponse(exchange, 400, "Invalid Order Block values provided: Lower bound must be less than upper.");
                        }
                    } else {
                        sendErrorResponse(exchange, 400, "Order Block values cannot be null.");
                    }
                } catch (Exception e) {
                    logger.error("Invalid JSON format or values for OB update: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 400, "Invalid JSON format or values: " + e.getMessage());
                }
            } else {
                sendErrorResponse(exchange, 405, "Method Not Allowed");
            }
        }
    }

    static class WebhookAlertHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            FirebaseToken decodedToken = validateFirebaseToken(exchange);
            if (decodedToken == null) {
                return;
            }
            if (!isProUser(decodedToken.getUid())) {
                sendErrorResponse(exchange, 403, "Pro subscription required for this feature.");
                return;
            }

            if ("POST".equals(exchange.getRequestMethod())) {
                String requestBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                try {
                    Map<String, String> requestMap = objectMapper.readValue(requestBody, Map.class);
                    String webhookUrl = requestMap.get("webhookUrl");
                    String messageContent = requestMap.get("messageContent");

                    if (webhookUrl != null && !webhookUrl.isEmpty() && messageContent != null && !messageContent.isEmpty()) {
                        logger.info("Simulating sending alert to webhook: {} with message: {}", webhookUrl, messageContent);
                        sendJsonResponse(exchange, 200, "{\"success\": true, \"message\": \"Alert simulation successful.\"}");
                    } else {
                        sendErrorResponse(exchange, 400, "Webhook URL and message content are required.");
                    }
                } catch (Exception e) {
                    logger.error("Invalid JSON format for webhook alert: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 400, "Invalid JSON format for webhook alert: " + e.getMessage());
                }
            } else {
                sendErrorResponse(exchange, 405, "Method Not Allowed");
            }
        }
    }

    static class AiInsightHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("POST".equals(exchange.getRequestMethod())) {
                String requestBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                try {
                    Kline latestKline = objectMapper.readValue(requestBody, Kline.class);

                    String prompt = "Analyze the following cryptocurrency market data (BTC/USDT) and provide a concise market commentary. " +
                            "Focus on the current price, RSI, EMAs, MACD, volume, identified zones, and predicted movement. " +
                            "Give insights into potential future price action. Keep it under 150 words. " +
                            "Format as a friendly, informative paragraph.\n\n" +
                            "Current Price: " + latestKline.getClose() + "\n" +
                            "RSI: " + latestKline.getRsi() + "\n" +
                            "EMA21: " + latestKline.getEma21() + "\n" +
                            "EMA50: " + latestKline.getEma50() + "\n" +
                            "MACD Line: " + latestKline.getMacdLine() + "\n" +
                            "MACD Signal: " + latestKline.getMacdSignal() + "\n" +
                            "Volume: " + latestKline.getVolume() + "\n" +
                            "BTC Zone Status: " + latestKline.getBtcZoneStatus() + "\n" +
                            "Liquidity Sweep Occurred: " + latestKline.isLiquiditySweepOccurred() + "\n" +
                            "Liquidation Heatmap Status: " + latestKline.getLiquidationHeatmapStatus() + "\n" +
                            "Predicted Movement: " + latestKline.getPredictedMovement() + "\n" +
                            "Target Zone: " + latestKline.getTargetZone() + "\n" +
                            "Altcoin Guidance: " + latestKline.getAltcoinGuidance() + "\n\n" +
                            "Market Commentary:";
                    logger.debug("Gemini AI prompt for Market Insight: {}", prompt);

                    // Gemini API Request Payload
                    String geminiRequestBody = String.format(
                            "{\"contents\": [{\"role\": \"user\", \"parts\": [{\"text\": \"%s\"}]}], \"generationConfig\": {\"maxOutputTokens\": 200}}", // Added maxOutputTokens for control
                            prompt.replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "") // Escape special characters
                    );
                    logger.debug("Gemini AI request body for Market Insight: {}", geminiRequestBody);

                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(URI.create(GEMINI_API_BASE_URL + GEMINI_MODEL + ":generateContent?key=" + GOOGLE_API_KEY))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(geminiRequestBody))
                            .build();

                    HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                    logger.debug("Raw Gemini AI response body for Market Insight: {}", response.body());

                    JsonNode geminiResponse = objectMapper.readTree(response.body());
                    String aiInsight = "No insight generated."; // Default value

                    // Parse Gemini API response
                    // Expected path: candidates[0].content.parts[0].text
                    if (geminiResponse.has("candidates") && geminiResponse.get("candidates").isArray() &&
                            geminiResponse.get("candidates").size() > 0 &&
                            geminiResponse.get("candidates").get(0).has("content") &&
                            geminiResponse.get("candidates").get(0).get("content").has("parts") &&
                            geminiResponse.get("candidates").get(0).get("content").get("parts").isArray() &&
                            geminiResponse.get("candidates").get(0).get("content").get("parts").size() > 0 &&
                            geminiResponse.get("candidates").get(0).get("content").get("parts").get(0).has("text")) {

                        aiInsight = geminiResponse.get("candidates").get(0).get("content").get("parts").get(0).get("text").asText();
                    } else if (geminiResponse.has("error")) {
                        aiInsight = "Gemini API Error: " + geminiResponse.get("error").get("message").asText();
                        logger.error("Gemini API Error for Market Insight: {}", aiInsight);
                    }

                    logger.debug("Final AI Insight after processing: {}", aiInsight);

                    sendJsonResponse(exchange, 200, String.format("{\"success\": true, \"insight\": \"%s\"}",
                            aiInsight.replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "")));

                } catch (IOException e) {
                    logger.error("Network/IO error communicating with Gemini API for AI insight: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 500, "Failed to connect to Google Gemini API. Ensure connectivity. Error: " + e.getMessage());
                } catch (Exception e) { // Catch general exceptions including JSON parsing issues
                    logger.error("Error generating AI insight or parsing Gemini response: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 500, "Failed to generate AI insight: " + e.getMessage());
                }
            } else {
                sendErrorResponse(exchange, 405, "Method Not Allowed");
            }
        }
    }

    static class AiSentimentHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("POST".equals(exchange.getRequestMethod())) {
                String requestBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                try {
                    Map<String, String> requestMap = objectMapper.readValue(requestBody, Map.class);
                    String newsText = requestMap.get("newsText");

                    if (newsText == null || newsText.isEmpty()) {
                        sendErrorResponse(exchange, 400, "News text is required for sentiment analysis.");
                        return;
                    }

                    String prompt = "Analyze the sentiment of the following news text regarding cryptocurrency markets. " +
                            "Categorize it as Positive, Negative, or Neutral, and provide a brief explanation (1-2 sentences). " +
                            "News Text: " + newsText + "\n\n" +
                            "Sentiment:";
                    logger.debug("Gemini AI prompt for Sentiment Analysis: {}", prompt);

                    // Gemini API Request Payload
                    String geminiRequestBody = String.format(
                            "{\"contents\": [{\"role\": \"user\", \"parts\": [{\"text\": \"%s\"}]}], \"generationConfig\": {\"maxOutputTokens\": 100}}", // Limit output for concise sentiment
                            prompt.replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "")
                    );
                    logger.debug("Gemini AI request body for Sentiment Analysis: {}", geminiRequestBody);

                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(URI.create(GEMINI_API_BASE_URL + GEMINI_MODEL + ":generateContent?key=" + GOOGLE_API_KEY))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(geminiRequestBody))
                            .build();

                    HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                    logger.debug("Raw Gemini AI response body for Sentiment Analysis: {}", response.body());

                    JsonNode geminiResponse = objectMapper.readTree(response.body());
                    String sentimentAnalysis = "No sentiment analysis generated.";

                    if (geminiResponse.has("candidates") && geminiResponse.get("candidates").isArray() &&
                            geminiResponse.get("candidates").size() > 0 &&
                            geminiResponse.get("candidates").get(0).has("content") &&
                            geminiResponse.get("candidates").get(0).get("content").has("parts") &&
                            geminiResponse.get("candidates").get(0).get("content").get("parts").isArray() &&
                            geminiResponse.get("candidates").get(0).get("content").get("parts").size() > 0 &&
                            geminiResponse.get("candidates").get(0).get("content").get("parts").get(0).has("text")) {

                        sentimentAnalysis = geminiResponse.get("candidates").get(0).get("content").get("parts").get(0).get("text").asText();
                    } else if (geminiResponse.has("error")) {
                        sentimentAnalysis = "Gemini API Error: " + geminiResponse.get("error").get("message").asText();
                        logger.error("Gemini API Error for Sentiment Analysis: {}", sentimentAnalysis);
                    }

                    logger.debug("Final AI Sentiment Analysis after processing: {}", sentimentAnalysis);

                    sendJsonResponse(exchange, 200, String.format("{\"success\": true, \"sentiment\": \"%s\"}",
                            sentimentAnalysis.replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "")));

                } catch (IOException e) {
                    logger.error("Network/IO error communicating with Gemini API for sentiment analysis: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 500, "Failed to connect to Google Gemini API. Ensure connectivity. Error: " + e.getMessage());
                } catch (Exception e) {
                    logger.error("Error generating AI sentiment analysis or parsing Gemini response: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 500, "Failed to generate AI sentiment analysis: " + e.getMessage());
                }
            } else {
                sendErrorResponse(exchange, 405, "Method Not Allowed");
            }
        }
    }

    static class AiEntryExitHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            FirebaseToken decodedToken = validateFirebaseToken(exchange);
            if (decodedToken == null) {
                return;
            }
            if (!isProUser(decodedToken.getUid())) {
                sendErrorResponse(exchange, 403, "Pro subscription required for this feature.");
                return;
            }

            if ("POST".equals(exchange.getRequestMethod())) {
                String requestBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                try {
                    Map<String, Object> marketDataMap = objectMapper.readValue(requestBody, Map.class);
                    String symbol = (String) marketDataMap.get("symbol");

                    List<Kline> symbolKlines = fetchKlines(symbol, "1h", 100);
                    if (symbolKlines.isEmpty()) {
                        sendErrorResponse(exchange, 500, "Could not fetch market data for " + symbol + ".");
                        return;
                    }
                    Kline latestSymbolData = analyzeKlineData(symbolKlines);
                    latestSymbolData.setSymbol(symbol);

                    String prompt = "Provide precise AI-generated entry and exit points for a LONG trade setup for " + symbol + ".\n" +
                            "Based on the following market data:\n" +
                            "Current Price: " + latestSymbolData.getClose() + "\n" +
                            "RSI: " + latestSymbolData.getRsi() + "\n" +
                            "EMA21: " + latestSymbolData.getEma21() + "\n" +
                            "EMA50: " + latestSymbolData.getEma50() + "\n" +
                            "MACD Line: " + latestSymbolData.getMacdLine() + "\n" +
                            "MACD Signal: " + latestSymbolData.getMacdSignal() + "\n" +
                            "Volume: " + latestSymbolData.getVolume() + "\n" +
                            "BTC Zone Status: " + (latestKlineData().getBtcZoneStatus() != null ? latestKlineData().getBtcZoneStatus() : "N/A") + " (for general market context)\n" +
                            "Liquidity Sweep Occurred (BTC): " + (latestKlineData().isLiquiditySweepOccurred() ? "Yes" : "No") + "\n" +
                            "Liquidation Heatmap Status (BTC): " + (latestKlineData().getLiquidationHeatmapStatus() != null ? latestKlineData().getLiquidationHeatmapStatus() : "N/A") + "\n\n" +
                            "Output only the recommendation in a concise format: " +
                            "Entry: [Price]\nStop Loss: [Price]\nTake Profit 1: [Price]\nTake Profit 2: [Price]\nReasoning: [Brief justification, 2-3 sentences]";
                    logger.debug("Gemini AI prompt for Entry/Exit: {}", prompt);

                    // Gemini API Request Payload
                    String geminiRequestBody = String.format(
                            "{\"contents\": [{\"role\": \"user\", \"parts\": [{\"text\": \"%s\"}]}], \"generationConfig\": {\"maxOutputTokens\": 200}}", // Limited output
                            prompt.replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "")
                    );
                    logger.debug("Gemini AI request body for Entry/Exit: {}", geminiRequestBody);

                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(URI.create(GEMINI_API_BASE_URL + GEMINI_MODEL + ":generateContent?key=" + GOOGLE_API_KEY))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(geminiRequestBody))
                            .build();

                    HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                    logger.debug("Raw Gemini AI response body for Entry/Exit: {}", response.body());

                    JsonNode geminiResponse = objectMapper.readTree(response.body());
                    String recommendation = "No recommendation generated.";

                    if (geminiResponse.has("candidates") && geminiResponse.get("candidates").isArray() &&
                            geminiResponse.get("candidates").size() > 0 &&
                            geminiResponse.get("candidates").get(0).has("content") &&
                            geminiResponse.get("candidates").get(0).get("content").has("parts") &&
                            geminiResponse.get("candidates").get(0).get("content").get("parts").isArray() &&
                            geminiResponse.get("candidates").get(0).get("content").get("parts").size() > 0 &&
                            geminiResponse.get("candidates").get(0).get("content").get("parts").get(0).has("text")) {

                        recommendation = geminiResponse.get("candidates").get(0).get("content").get("parts").get(0).get("text").asText();
                    } else if (geminiResponse.has("error")) {
                        recommendation = "Gemini API Error: " + geminiResponse.get("error").get("message").asText();
                        logger.error("Gemini API Error for Entry/Exit: {}", recommendation);
                    }

                    logger.debug("Final AI Entry/Exit recommendation after processing: {}", recommendation);

                    sendJsonResponse(exchange, 200, String.format("{\"success\": true, \"recommendation\": \"%s\"}",
                            recommendation.replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "")));

                } catch (IOException e) {
                    logger.error("Network/IO error communicating with Gemini API for AI entry/exit: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 500, "Failed to connect to Google Gemini API. Ensure connectivity. Error: " + e.getMessage());
                } catch (Exception e) {
                    logger.error("Error generating AI entry/exit or parsing Gemini response: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 500, "Failed to generate AI entry/exit points: " + e.getMessage());
                }
            } else {
                sendErrorResponse(exchange, 405, "Method Not Allowed");
            }
        }
    }

    static class AltcoinScannerHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            FirebaseToken decodedToken = validateFirebaseToken(exchange);
            if (decodedToken == null) {
                return;
            }
            if (!isProUser(decodedToken.getUid())) {
                sendErrorResponse(exchange, 403, "Pro subscription required for this feature.");
                return;
            }

            if ("GET".equals(exchange.getRequestMethod())) {
                try {
                    List<ScanResult> scanResults = performAltcoinScan();
                    String jsonResults = objectMapper.writeValueAsString(scanResults);
                    sendJsonResponse(exchange, 200, String.format("{\"success\": true, \"results\": %s}", jsonResults));
                } catch (Exception e) {
                    logger.error("Error performing altcoin scan: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 500, "Failed to perform altcoin scan: " + e.getMessage());
                }
            } else {
                sendErrorResponse(exchange, 405, "Method Not Allowed");
            }
        }
    }

    static class SignupHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("POST".equals(exchange.getRequestMethod())) {
                String requestBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                try {
                    Map<String, String> requestMap = objectMapper.readValue(requestBody, Map.class);
                    String email = requestMap.get("email");
                    String password = requestMap.get("password");

                    if (email == null || email.isEmpty() || password == null || password.isEmpty()) {
                        sendErrorResponse(exchange, 400, "Email and password are required.");
                        return;
                    }
                    if (password.length() < 6) {
                        sendErrorResponse(exchange, 400, "Password must be at least 6 characters long.");
                        return;
                    }

                    UserRecord.CreateRequest createRequest = new UserRecord.CreateRequest()
                            .setEmail(email)
                            .setPassword(password);
                    UserRecord userRecord = firebaseAuth.createUser(createRequest);
                    logger.info("Successfully created new user: {}", userRecord.getUid());

                    String customToken = firebaseAuth.createCustomToken(userRecord.getUid());

                    Map<String, Object> userData = new HashMap<>();
                    userData.put("email", email);
                    userData.put("isProUser", true); // Initially true for trial - this field is redundant with new logic but kept for compatibility
                    userData.put("hasConvertedToPro", false); // New field for trial conversion
                    userData.put("trialStartTime", Instant.now().toEpochMilli()); // Trial starts now
                    userData.put("trialDurationDays", 3L); // 3-day trial (use Long for Firestore compatibility)
                    ApiFuture<WriteResult> docRef = firestoreDb.collection("users").document(userRecord.getUid()).set(userData);
                    docRef.get();

                    sendJsonResponse(exchange, 200, String.format("{\"success\": true, \"customToken\": \"%s\", \"isProUser\": true}", customToken));

                } catch (FirebaseAuthException e) {
                    logger.error("Firebase Auth Error during signup: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 400, "Signup failed: " + e.getMessage());
                } catch (Exception e) {
                    logger.error("Error during signup: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 500, "An unexpected error occurred during signup.");
                }
            } else {
                sendErrorResponse(exchange, 405, "Method Not Allowed");
            }
        }
    }

    static class LoginHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("POST".equals(exchange.getRequestMethod())) {
                String requestBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                try {
                    Map<String, String> requestMap = objectMapper.readValue(requestBody, Map.class);
                    String email = requestMap.get("email");

                    if (email == null || email.isEmpty()) {
                        sendErrorResponse(exchange, 400, "Email is required.");
                        return;
                    }

                    UserRecord userRecord = firebaseAuth.getUserByEmail(email);
                    String uid = userRecord.getUid();

                    String customToken = firebaseAuth.createCustomToken(uid);

                    boolean proUser = isProUser(uid); // Uses updated logic to check trial

                    sendJsonResponse(exchange, 200, String.format("{\"success\": true, \"customToken\": \"%s\", \"isProUser\": %b}", customToken, proUser));

                } catch (FirebaseAuthException e) {
                    logger.error("Firebase Auth Error during login: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 401, "Login failed: Invalid credentials or user not found.");
                } catch (Exception e) {
                    logger.error("Error during login: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 500, "An unexpected error occurred during login.");
                }
            } else {
                sendErrorResponse(exchange, 405, "Method Not Allowed");
            }
        }
    }

    static class UserDataHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            FirebaseToken decodedToken = validateFirebaseToken(exchange);
            if (decodedToken == null) {
                return;
            }

            if ("GET".equals(exchange.getRequestMethod())) {
                String uid = decodedToken.getUid();
                try {
                    DocumentReference docRef = firestoreDb.collection("users").document(uid);
                    ApiFuture<DocumentSnapshot> future = docRef.get();
                    DocumentSnapshot document = future.get();

                    if (document.exists()) {
                        boolean isProUserStatus = isProUser(uid); // Get actual status (trial or converted)
                        String email = document.getString("email");
                        // Use hasConvertedToPro from document, default to false if not exists
                        Boolean hasConvertedToPro = document.getBoolean("hasConvertedToPro");
                        if (hasConvertedToPro == null) hasConvertedToPro = false;

                        // Use trialStartTime and trialDurationDays from document, default to 0 if not exists
                        Long trialStartTime = document.getLong("trialStartTime");
                        if (trialStartTime == null) trialStartTime = 0L;
                        Long trialDurationDays = document.getLong("trialDurationDays");
                        if (trialDurationDays == null) trialDurationDays = 0L;


                        Map<String, Object> responseData = new HashMap<>();
                        responseData.put("success", true);
                        responseData.put("email", email);
                        responseData.put("isProUser", isProUserStatus);
                        responseData.put("hasConvertedToPro", hasConvertedToPro);
                        responseData.put("trialStartTime", trialStartTime);
                        responseData.put("trialDurationDays", trialDurationDays);


                        sendJsonResponse(exchange, 200, objectMapper.writeValueAsString(responseData));
                    } else {
                        sendErrorResponse(exchange, 404, "User data not found.");
                    }
                } catch (Exception e) {
                    logger.error("Error fetching user data: {}", e.getMessage(), e);
                    sendErrorResponse(exchange, 500, "Failed to fetch user data.");
                }
            } else {
                sendErrorResponse(exchange, 405, "Method Not Allowed");
            }
        }
    }

    private static void fetchAndAnalyzeKlineData(String symbol) {
        try {
            List<Kline> fetchedKlines = fetchKlines(symbol, "1h", 100);

            if (!fetchedKlines.isEmpty()) {
                Kline latestAnalyzedKline = analyzeKlineData(fetchedKlines);

                klinesData.clear();
                klinesData.addAll(fetchedKlines);
                if (!klinesData.isEmpty()) {
                    klinesData.set(klinesData.size() - 1, latestAnalyzedKline);
                }
                logger.info("Fetched and analyzed latest {} kline.", symbol);

            } else {
                logger.warn("No klines data received for {}.", symbol);
            }

        } catch (IOException | InterruptedException e) {
            logger.error("Error fetching klines from Binance: {}", e.getMessage(), e);
        } catch (NumberFormatException e) {
            logger.error("Error parsing klines data (number format): {}", e.getMessage(), e);
        }
    }

    // Generic kline fetching function
    private static List<Kline> fetchKlines(String symbol, String interval, int limit) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(String.format("%s?symbol=%s&interval=%s&limit=%d", BINANCE_API_URL, symbol, interval, limit)))
                .build();

        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        String json = response.body();

        List<List<Object>> rawKlines = objectMapper.readValue(json, List.class);
        List<Kline> klines = new ArrayList<>();
        for (List<Object> rawKline : rawKlines) {
            klines.add(new Kline(
                    ((Number) rawKline.get(0)).longValue(), // Open time (changed to long)
                    Double.parseDouble((String) rawKline.get(1)), // Open
                    Double.parseDouble((String) rawKline.get(2)), // High
                    Double.parseDouble((String) rawKline.get(3)), // Low
                    Double.parseDouble((String) rawKline.get(4)), // Close
                    Double.parseDouble((String) rawKline.get(5))  // Volume
            ));
        }
        return klines;
    }

    private static Kline analyzeKlineData(List<Kline> klines) {
        if (klines.isEmpty()) {
            return new Kline();
        }

        Kline latestKline = klines.get(klines.size() - 1);
        double currentPrice = latestKline.getClose(); // Use getter

        // Simplified RSI calculation (replace with more accurate if needed)
        double rsi = (new Random().nextDouble() * 70) + 15;
        if (klines.size() > 14) {
            double avgGain = 0;
            double avgLoss = 0;
            for (int i = klines.size() - 14; i < klines.size(); i++) {
                if (i > 0) {
                    double change = klines.get(i).getClose() - klines.get(i-1).getClose(); // Use getter
                    if (change > 0) avgGain += change;
                    else avgLoss += Math.abs(change);
                }
            }
            if (avgLoss == 0) rsi = 100;
            else {
                double rs = avgGain / avgLoss;
                rsi = 100 - (100 / (1 + rs));
            }
            rsi = Math.max(0, Math.min(100, rsi)); // Clamp RSI between 0 and 100
        }
        latestKline.setRsi(rsi);

        // Simplified EMA calculation (replace with more accurate if needed)
        // For accurate EMA, you need previous EMA values. This is a simple average for first X periods, then EMA.
        double ema21 = currentPrice;
        double ema50 = currentPrice;

        if (klines.size() >= 50) { // Need at least 50 candles for a reasonable 50 EMA start
            // Simple SMA for initial period
            double sum21 = 0;
            for (int i = klines.size() - 21; i < klines.size(); i++) sum21 += klines.get(i).getClose();
            ema21 = sum21 / 21;

            double sum50 = 0;
            for (int i = klines.size() - 50; i < klines.size(); i++) sum50 += klines.get(i).getClose();
            ema50 = sum50 / 50;

            // Apply EMA formula for the latest candle (simplified, assumes previous EMA is the initial SMA)
            double multiplier21 = 2.0 / (21 + 1);
            ema21 = (latestKline.getClose() - ema21) * multiplier21 + ema21;

            double multiplier50 = 2.0 / (50 + 1);
            ema50 = (latestKline.getClose() - ema50) * multiplier50 + ema50;
        } else if (klines.size() >= 21) { // Only calculate 21 EMA if enough data
            double sum21 = 0;
            for (int i = klines.size() - 21; i < klines.size(); i++) sum21 += klines.get(i).getClose();
            ema21 = sum21 / 21;
            double multiplier21 = 2.0 / (21 + 1);
            ema21 = (latestKline.getClose() - ema21) * multiplier21 + ema21;
        }
        latestKline.setEma21(ema21);
        latestKline.setEma50(ema50);

        // Simplified MACD calculation (random for demo purposes)
        double macdLine = (new Random().nextDouble() * 200) - 100;
        double macdSignal = macdLine * (0.8 + new Random().nextDouble() * 0.4);
        latestKline.setMacdLine(macdLine);
        latestKline.setMacdSignal(macdSignal);

        String btcZoneStatus = "Neutral Zone";
        if (currentPrice >= userDefinedObLower && currentPrice <= userDefinedObUpper) {
            btcZoneStatus = String.format("In User-Defined Demand OB (%.0f-%.0f)", userDefinedObLower, userDefinedObUpper);
        } else if (currentPrice < userDefinedObLower && (userDefinedObLower - currentPrice) / userDefinedObLower < 0.01) {
            btcZoneStatus = String.format("Approaching User-Defined Demand OB (%.0f)", userDefinedObLower);
        } else if (currentPrice > userDefinedObUpper && (currentPrice - userDefinedObUpper) / currentPrice < 0.01) {
            btcZoneStatus = String.format("Approaching User-Defined Supply OB (%.0f)", userDefinedObUpper);
        } else {
            if (ema21 != 0.0 && ema50 != 0.0) { // Check if EMAs are calculated
                if (currentPrice > ema21 && currentPrice > ema50) {
                    btcZoneStatus = "Bullish Zone (Above EMAs)";
                } else if (currentPrice < ema21 && currentPrice < ema50) {
                    btcZoneStatus = "Bearish Zone (Below EMAs)";
                } else {
                    btcZoneStatus = "Consolidating (Between EMAs)";
                }
            }
        }
        latestKline.setBtcZoneStatus(btcZoneStatus);

        boolean liquiditySweepOccurred = false;
        if (klines.size() >= 2) {
            Kline prevKline = klines.get(klines.size() - 2);
            // Check for wicks reaching below previous low then closing higher (bullish sweep)
            if (latestKline.getLow() < prevKline.getLow() && latestKline.getClose() > prevKline.getClose()) {
                liquiditySweepOccurred = true;
            }
            // Check for wicks reaching above previous high then closing lower (bearish sweep)
            else if (latestKline.getHigh() > prevKline.getHigh() && latestKline.getClose() < prevKline.getClose()) {
                liquiditySweepOccurred = true;
            }
        }
        latestKline.setLiquiditySweepOccurred(liquiditySweepOccurred);

        String liquidationHeatmapStatus = "Neutral Liquidity";
        if (latestKline.isLiquiditySweepOccurred()) {
            liquidationHeatmapStatus = "Recent Liquidity Grab Detected";
        } else if (currentPrice < userDefinedObLower && (userDefinedObLower - currentPrice) / currentPrice < 0.005) { // within 0.5% of lower OB
            liquidationHeatmapStatus = "Potential Demand Zone Liquidity (approaching OB)";
        } else if (currentPrice > userDefinedObUpper && (currentPrice - userDefinedObUpper) / currentPrice < 0.005) { // within 0.5% of upper OB
            liquidationHeatmapStatus = "Potential Demand Zone Liquidity (approaching OB)"; // Fixed typo for consistency
        } else {
            // Simulate impulsive moves if significant price change occurred recently
            if (klines.size() >= 2) {
                double priceChangePercent = Math.abs(latestKline.getClose() - klines.get(klines.size() - 2).getClose()) / klines.get(klines.size() - 2).getClose();
                if (priceChangePercent > 0.01) { // More than 1% change in last candle
                    liquidationHeatmapStatus = "Impulsive Moves Detected";
                }
            }
        }
        latestKline.setLiquidationHeatmapStatus(liquidationHeatmapStatus);

        String predictedMovement = "Sideways";
        String targetZone = "Current Range";

        if (latestKline.isLiquiditySweepOccurred()) {
            if (latestKline.getClose() > klines.get(klines.size() - 2).getClose()) {
                predictedMovement = "Up (Reversal after sweep)";
                targetZone = String.format("$%.0f - $%.0f", currentPrice, currentPrice + 500);
            } else {
                predictedMovement = "Down (Continuation after sweep)";
                targetZone = String.format("$%.0f - $%.0f", currentPrice, currentPrice - 500);
            }
        } else if (latestKline.getBtcZoneStatus().contains("Demand OB")) {
            predictedMovement = "Up (Bounce from Demand)";
            targetZone = String.format("$%.0f - $%.0f", userDefinedObUpper, userDefinedObUpper + 500);
        } else if (latestKline.getEma21() != null && latestKline.getEma50() != null) {
            if (currentPrice > latestKline.getEma21() && latestKline.getEma21() > latestKline.getEma50()) {
                predictedMovement = "Up (Bullish Trend)";
                targetZone = String.format("$%.0f - $%.0f", currentPrice + 200, currentPrice + 700);
            } else if (currentPrice < latestKline.getEma21() && latestKline.getEma21() < latestKline.getEma50()) {
                predictedMovement = "Down (Bearish Trend)";
                targetZone = String.format("$%.0f - $%.0f", currentPrice - 200, currentPrice - 700);
            }
        } else if (latestKline.getRsi() != null) {
            if (latestKline.getRsi() > 70) {
                predictedMovement = "Down (Overbought)";
                targetZone = String.format("$%.0f - $%.0f", currentPrice - 200, currentPrice - 500);
            } else if (latestKline.getRsi() < 30) {
                predictedMovement = "Up (Oversold)";
                targetZone = String.format("$%.0f - $%.0f", currentPrice + 200, currentPrice + 500);
            }
        }

        latestKline.setPredictedMovement(predictedMovement);
        latestKline.setTargetZone(targetZone);

        String altcoinGuidance = "WAIT for clearer signals on BTC before aggressive altcoin entries.";
        // Simplified guidance for altcoins based on BTC analysis
        if (latestKline.getBtcZoneStatus().contains("Demand OB") || (latestKline.getRsi() != null && latestKline.getRsi() < 30)) {
            altcoinGuidance = "BTC is in a strong BUYING zone. Consider accumulating altcoins for long-term growth.";
        } else if (latestKline.isLiquiditySweepOccurred() && latestKline.getPredictedMovement().contains("Up")) {
            altcoinGuidance = "BTC showed a bullish liquidity sweep. Short-term altcoin opportunities may arise, but exercise caution.";
        } else if (latestKline.getPredictedMovement().contains("Down") || (latestKline.getRsi() != null && latestKline.getRsi() > 70)) {
            altcoinGuidance = "BTC shows bearish signs. AVOID buying altcoins now; consider taking profits or hedging.";
        } else if (latestKline.getBtcZoneStatus().contains("Consolidating")) {
            altcoinGuidance = "BTC is consolidating. Monitor altcoins for potential breakouts after BTC makes a decisive move.";
        }
        latestKline.setAltcoinGuidance(altcoinGuidance);

        return latestKline;
    }

    private static Kline latestKlineData() {
        // Ensure that if klinesData is empty, we return a default Kline
        return klinesData.isEmpty() ? new Kline() : klinesData.get(klinesData.size() - 1);
    }

    // --- Altcoin Scanning Logic ---

    // Expanded list of top altcoins for scanning
    private static final String[] TOP_ALTCOINS = {
            "ETHUSDT", "SOLUSDT", "ADAUSDT", "XRPUSDT", "DOGEUSDT", "BNBUSDT", "LTCUSDT",
            "AVAXUSDT", "DOTUSDT", "LINKUSDT", "TRXUSDT", "BCHUSDT", "XLMUSDT", "ETCUSDT",
            "ICPUSDT", "APTUSDT", "NEARUSDT", "ATOMUSDT", "UNIUSDT", "FILUSDT", "IMXUSDT",
            "QNTUSDT", "CRVUSDT", "MATICUSDT", "OPUSDT", "ARBUSD", "VETUSDT", "EGLDUSDT",
            "GRTUSDT", "FTMUSDT", "SANDUSDT", "MANAUSDT"
    };
    private static final String[] SCAN_TIMEFRAMES = {"1h", "4h"};

    private static List<ScanResult> performAltcoinScan() throws IOException, InterruptedException {
        List<ScanResult> results = new ArrayList<>();
        Kline btc1hData = null;
        try {
            List<Kline> btcKlines = fetchKlines("BTCUSDT", "1h", 50); // Get recent BTC data
            if (!btcKlines.isEmpty()) {
                btc1hData = analyzeKlineData(btcKlines);
            }
        } catch (Exception e) {
            logger.error("Could not fetch BTC 1h data for altcoin scanning filter: {}", e.getMessage());
        }

        String btcTrend = "Unknown";
        if (btc1hData != null) {
            if (btc1hData.getPredictedMovement().contains("Up") && btc1hData.getLiquidationHeatmapStatus().contains("Demand")) {
                btcTrend = "Bullish";
            } else if (btc1hData.getPredictedMovement().contains("Down") || btc1hData.getLiquidationHeatmapStatus().contains("Supply")) {
                btcTrend = "Bearish";
            } else {
                btcTrend = "Neutral";
            }
        }

        // Apply BTC Correlation Filter
        if (btcTrend.equals("Bearish") || btc1hData == null || (btc1hData.getPredictedMovement().contains("Down") && btc1hData.getLiquidationHeatmapStatus().contains("Impulsive"))) {
            logger.warn("Altcoin scan aborted: BTC is showing sharp downside movement or high volatility ({}).", btcTrend);
            // Optionally add a single message to results indicating no scan due to BTC
            // return Collections.singletonList(new ScanResult("N/A", "N/A", 0,0,0,0,0,"N/A",0,"N/A","N/A", "Scan aborted due to bearish/volatile BTC.", ""));
            return results; // Return empty if BTC is not favorable
        }


        Random random = new Random(); // Used for simulated aspects

        for (String symbol : TOP_ALTCOINS) {
            for (String tf : SCAN_TIMEFRAMES) {
                logger.info("Scanning {} on {} timeframe...", symbol, tf);
                List<Kline> klines = fetchKlines(symbol, tf, 50); // Fetch more candles for analysis
                if (klines.size() < 20) { // Need sufficient data for analysis
                    logger.warn("Not enough klines data for {} on {}. Skipping.", symbol, tf);
                    continue;
                }

                // Filter: Ignore coins with very low volume or choppy/no-body candles
                double avgVolume = klines.subList(Math.max(0, klines.size() - 10), klines.size()).stream()
                        .mapToDouble(Kline::getVolume).average().orElse(0.0);
                // ADJUSTED VOLUME THRESHOLD: 100 for base asset volume, more permissive.
                // This value might still be high for some very illiquid altcoins, but should pass many.
                // You might need to fine-tune this based on actual volume units (base asset volume vs. quote asset volume)
                // and the specific interval (1h vs 4h).
                if (avgVolume < 100) { // Example threshold: 100 units of base asset (e.g., 100 ETH, 100 SOL)
                    logger.debug("Skipping {} on {} due to low average volume (avg {}).", symbol, tf, String.format("%.2f", avgVolume));
                    continue;
                }

                Kline latestKline = klines.get(klines.size() - 1);
                double candleRange = latestKline.getHigh() - latestKline.getLow();
                double bodySize = Math.abs(latestKline.getClose() - latestKline.getOpen());

                // Check for choppy/no-body candle: if body is less than 10% of total candle range, skip.
                // This helps filter out noisy or indecisive candles. Added range > 0 check.
                if (candleRange > 0 && bodySize / candleRange < 0.1) {
                    logger.debug("Skipping {} on {} due to choppy/no-body candle (body/range: {}).", symbol, tf, String.format("%.2f", bodySize / candleRange));
                    continue;
                }

                double currentPrice = latestKline.getClose();


                // 1. Price Structure: Recent strong downward move followed by sideways consolidation or higher lows.
                boolean strongDownwardMove = isStrongDownwardMove(klines, 10); // Check last 10 candles
                boolean consolidatingOrHigherLows = isConsolidatingOrHigherLows(klines, 10); // Check last 10 candles

                if (!strongDownwardMove || !consolidatingOrHigherLows) {
                    logger.debug("{} on {} does not meet price structure criteria (strongDownwardMove: {}, consolidatingOrHigherLows: {}).", symbol, tf, strongDownwardMove, consolidatingOrHigherLows);
                    continue;
                }

                // 2. Presence of a bullish candlestick reversal pattern in the last 1–3 candles
                boolean hasReversalPattern = false;
                String setupType = "Reversal"; // Default for now
                String patternName = "No pattern";

                if (klines.size() >= 3) {
                    Kline c0 = klines.get(klines.size() - 1); // current candle
                    Kline c1 = klines.get(klines.size() - 2); // previous candle
                    Kline c2 = klines.get(klines.size() - 3); // two candles ago

                    if (isBullishEngulfing(c0, c1)) {
                        hasReversalPattern = true; patternName = "Bullish Engulfing";
                    } else if (isHammer(c0)) {
                        hasReversalPattern = true; patternName = "Hammer";
                    } else if (isMorningStar(c0, c1, c2)) {
                        hasReversalPattern = true; patternName = "Morning Star";
                    }
                }
                latestKline.setPredictedMovement(patternName.contains("Bullish") || patternName.contains("Hammer") || patternName.contains("Morning Star") ? "Up (Pattern)" : "Sideways");


                if (!hasReversalPattern) {
                    logger.debug("{} on {} does not show a bullish reversal pattern.", symbol, tf);
                    continue;
                }

                // 3. Support & Volume Confirmation: Setup must occur near a recent key support zone. Volume increasing.
                // Approximating "key support zone" as near the lowest low in the last ~10-20 candles
                double lowestLowRecent = klines.subList(Math.max(0, klines.size() - 20), klines.size()).stream()
                        .mapToDouble(Kline::getLow).min().orElse(latestKline.getLow());
                boolean nearSupport = (currentPrice - lowestLowRecent) / lowestLowRecent < 0.01; // Within 1% of recent low

                double volumeReversalCandle = latestKline.getVolume();
                double prevAvgVolume = klines.subList(Math.max(0, klines.size() - 6), klines.size() - 1).stream()
                        .mapToDouble(Kline::getVolume).average().orElse(0.0);
                boolean hasIncreasingVolume = volumeReversalCandle > prevAvgVolume * 1.2; // 20% increase over previous 5 candles avg

                if (!nearSupport) {
                    logger.debug("{} on {} not near a strong support.", symbol, tf);
                    continue;
                }
                // This volume confirmation can be a soft filter, so we might not always `continue` if it fails
                // For now, let's keep it strict to see if we get any results with it.
                if (!hasIncreasingVolume) {
                    logger.debug("{} on {} volume not increasing with reversal.", symbol, tf);
                    continue;
                }


                // 4. Entry, Stop Loss, and Take Profit
                double entry = currentPrice;
                // Stop-loss just below the most recent local swing low (e.g., low of the reversal candle or slightly below)
                double swingLow = klines.subList(Math.max(0, klines.size() - 5), klines.size()).stream() // last 5 candles
                        .mapToDouble(Kline::getLow).min().orElse(latestKline.getLow());
                // Ensure stopLoss is actually below entry and swingLow to prevent invalid trades
                double stopLoss = swingLow * 0.995;
                if (stopLoss >= entry) { // If calculated SL is above or at entry, adjust to a safe margin below entry
                    stopLoss = entry * 0.99; // 1% below current price
                    logger.warn("Adjusted stop loss for {} on {} as calculated SL was invalid.", symbol, tf);
                }


                // Define 3 take-profit levels: (approximate targets)
                // TP1: Nearest minor resistance (e.g., 1.5% - 2.5% above entry)
                double takeProfit1 = entry * (1.015 + random.nextDouble() * 0.01);
                // TP2: Previous structural high or Fibonacci 0.382–0.5 (e.g., 3% - 5% above entry)
                double takeProfit2 = entry * (1.03 + random.nextDouble() * 0.02);
                // TP3: Major resistance or Fib 0.618–0.786 (e.g., 6% - 10% above entry)
                double takeProfit3 = entry * (1.06 + random.nextDouble() * 0.04);

                // Ensure TPs are in increasing order and above SL
                takeProfit1 = Math.max(takeProfit1, entry * 1.005); // At least 0.5% above entry
                takeProfit2 = Math.max(takeProfit2, takeProfit1 * 1.005);
                takeProfit3 = Math.max(takeProfit3, takeProfit2 * 1.005);


                // 5. Risk-Reward Validation: Ensure Risk-to-Reward Ratio is at least 1:2.
                double risk = entry - stopLoss;
                if (risk <= 0) { // Stop loss is above or at entry, invalid
                    logger.debug("{} on {} has invalid stop loss (risk <= 0) after adjustment.", symbol, tf);
                    continue;
                }
                double reward1 = takeProfit1 - entry;
                // double reward2 = takeProfit2 - entry; // Not used for RRR calculation here
                // double reward3 = takeProfit3 - entry; // Not used for RRR calculation here

                double rrr1 = reward1 / risk;

                if (rrr1 < 2.0) { // If even TP1 doesn't meet 1:2, discard
                    logger.debug("{} on {} does not meet 1:2 Risk-Reward for TP1 (RRR: {}).", symbol, tf, String.format("%.1f", rrr1));
                    continue;
                }

                // 6. Confidence Score
                int confidenceScore = 50; // Base score
                StringBuilder summaryBuilder = new StringBuilder();
                summaryBuilder.append(patternName).append(" detected near support.");

                if (strongDownwardMove) { confidenceScore += 10; summaryBuilder.append(" After strong downward move."); }
                if (consolidatingOrHigherLows) { confidenceScore += 5; summaryBuilder.append(" Followed by consolidation."); }
                if (nearSupport) { confidenceScore += 15; summaryBuilder.append(" At key support zone."); }
                if (hasIncreasingVolume) { confidenceScore += 10; summaryBuilder.append(" Confirmed by increasing volume."); }
                if (latestKline.getRsi() != null && latestKline.getRsi() < 30) { confidenceScore += 10; summaryBuilder.append(" RSI oversold (<30)."); }

                confidenceScore = Math.min(confidenceScore, 99); // Cap confidence score

                String summary = summaryBuilder.toString().trim();
                if (summary.isEmpty()) summary = "Potential long setup identified.";


                results.add(new ScanResult(
                        symbol,
                        tf,
                        entry,
                        stopLoss,
                        takeProfit1,
                        takeProfit2,
                        takeProfit3,
                        String.format("%.1f:1", rrr1), // Report RRR for TP1 for simplicity
                        confidenceScore,
                        btcTrend, // BTC trend captured once at the start of scan
                        setupType,
                        summary,
                        String.format("https://www.tradingview.com/chart/?symbol=BINANCE:%s%s", symbol, tf.equals("1d") ? "" : "&interval=" + tf.toUpperCase()) // TradingView link
                ));
            }
        }
        logger.info("Altcoin scan completed. Found {} high-quality setups.", results.size());
        return results;
    }

    // --- Helper functions for candlestick patterns and price action ---

    /**
     * Checks for a strong downward move in the last 'lookback' candles.
     * Defined as mostly bearish candles with significant body.
     */
    private static boolean isStrongDownwardMove(List<Kline> klines, int lookback) {
        if (klines.size() < lookback + 1) return false;
        int bearishCount = 0;
        double totalChange = 0;
        List<Kline> recentKlines = klines.subList(klines.size() - lookback, klines.size());

        for (Kline kline : recentKlines) {
            double body = kline.getOpen() - kline.getClose(); // Positive if bearish
            double range = kline.getHigh() - kline.getLow();
            if (body > 0 && range > 0 && body / range > 0.4) { // Significant bearish candle, avoid division by zero
                bearishCount++;
            }
            totalChange += (kline.getClose() - kline.getOpen());
        }
        // At least 60% of candles are bearish and significant overall downward movement
        return bearishCount >= lookback * 0.6 && totalChange < 0;
    }

    /**
     * Checks for sideways consolidation or formation of higher lows.
     */
    private static boolean isConsolidatingOrHigherLows(List<Kline> klines, int lookback) {
        if (klines.size() < lookback + 1) return false;
        List<Kline> recentKlines = klines.subList(klines.size() - lookback, klines.size());

        double highestHigh = recentKlines.stream().mapToDouble(Kline::getHigh).max().orElse(0.0);
        double lowestLow = recentKlines.stream().mapToDouble(Kline::getLow).min().orElse(0.0);
        double currentPrice = klines.get(klines.size() - 1).getClose();

        // Sideways consolidation: price range is tight, ensure currentPrice is not zero to avoid division by zero
        boolean isConsolidating = currentPrice > 0 && (highestHigh - lowestLow) / currentPrice < 0.03; // Within 3% range

        // Higher lows: check if recent lows are increasing
        boolean hasHigherLows = true;
        if (recentKlines.size() > 2) {
            for (int i = 1; i < recentKlines.size(); i++) {
                if (recentKlines.get(i).getLow() < recentKlines.get(i-1).getLow()) {
                    hasHigherLows = false;
                    break;
                }
            }
            // Add check for actual increasing pattern
            if (hasHigherLows) {
                // Ensure there's at least one clear higher low sequence to confirm
                int higherLowCount = 0;
                for (int i = 1; i < recentKlines.size(); i++) {
                    if (recentKlines.get(i).getLow() > recentKlines.get(i-1).getLow()) {
                        higherLowCount++;
                    }
                }
                if (higherLowCount == 0 && !isConsolidating) { // If no higher lows and not consolidating, then it's not meeting criteria
                    hasHigherLows = false;
                }
            }

        } else {
            hasHigherLows = false; // Not enough candles to check for higher lows
        }

        return isConsolidating || hasHigherLows;
    }


    /**
     * Checks for a Bullish Engulfing pattern.
     * Current candle (c0) is bullish and fully engulfs the body of the previous bearish candle (c1).
     */
    private static boolean isBullishEngulfing(Kline c0, Kline c1) {
        // c1 must be bearish
        boolean c1Bearish = c1.getClose() < c1.getOpen();
        // c0 must be bullish
        boolean c0Bullish = c0.getClose() > c0.getOpen();

        if (c1Bearish && c0Bullish) {
            // c0's open is below c1's close, and c0's close is above c1's open
            // This ensures c0 engulfs c1's body
            return c0.getOpen() <= c1.getClose() && c0.getClose() >= c1.getOpen();
        }
        return false;
    }

    /**
     * Checks for a Hammer pattern.
     * Small body at the top, long lower wick, little or no upper wick.
     * Can be bullish or bearish, but we look for bullish context (after downtrend).
     */
    private static boolean isHammer(Kline c0) {
        double body = Math.abs(c0.getClose() - c0.getOpen());
        double totalRange = c0.getHigh() - c0.getLow();
        // Avoid division by zero if candle has no range
        if (totalRange == 0) return false;

        double lowerWick = Math.min(c0.getOpen(), c0.getClose()) - c0.getLow();
        double upperWick = c0.getHigh() - Math.max(c0.getOpen(), c0.getClose());

        // Body is small relative to total range (e.g., less than 30%)
        boolean smallBody = body / totalRange <= 0.3;
        // Long lower wick (at least twice the body size, and greater than zero)
        boolean longLowerWick = lowerWick >= (2 * body) && lowerWick > 0;
        // Little or no upper wick (less than 10% of total range)
        boolean smallUpperWick = upperWick / totalRange <= 0.1;

        return smallBody && longLowerWick && smallUpperWick;
    }

    /**
     * Checks for a Morning Star pattern.
     * 1. Large bearish candle (c2)
     * 2. Small-bodied candle (c1) that gaps down (or has low near c2's low)
     * 3. Large bullish candle (c0) that gaps up (or has high near c1's high) and closes significantly into c2's body.
     */
    private static boolean isMorningStar(Kline c0, Kline c1, Kline c2) {
        // c2: large bearish candle
        boolean c2Bearish = c2.getClose() < c2.getOpen();
        boolean c2LargeBody = (c2.getHigh() - c2.getLow()) > 0 && Math.abs(c2.getClose() - c2.getOpen()) / (c2.getHigh() - c2.getLow()) > 0.6; // Body is > 60% of range

        // c1: small-bodied (star) candle, ideally gaps down
        boolean c1SmallBody = (c1.getHigh() - c1.getLow()) > 0 && Math.abs(c1.getClose() - c1.getOpen()) / (c1.getHigh() - c1.getLow()) < 0.4; // Body is < 40% of range
        boolean c1GapsDown = c1.getHigh() < c2.getLow(); // Star's high is below c2's low (gap)

        // c0: large bullish candle, ideally gaps up and closes significantly into c2's body.
        boolean c0Bullish = c0.getClose() > c0.getOpen();
        boolean c0LargeBody = (c0.getHigh() - c0.getLow()) > 0 && Math.abs(c0.getClose() - c0.getOpen()) / (c0.getHigh() - c0.getLow()) > 0.6;
        boolean c0GapsUp = c0.getLow() > c1.getHigh(); // Bullish candle's low is above star's high (gap)
        boolean c0ClosesIntoC2 = c0.getClose() > (c2.getOpen() + c2.getClose()) / 2; // Closes above mid-point of c2 body

        return c2Bearish && c2LargeBody && c1SmallBody && c1GapsDown && c0Bullish && c0LargeBody && c0GapsUp && c0ClosesIntoC2;
    }


    // --- Data Models (Lombok Annotations Removed - Manual Implementations) ---

    static class Kline {
        private long openTime; // Changed to long
        private double open;
        private double high;
        private double low;
        private double close;
        private double volume;

        // Calculated/Inferred fields (initially null or 0)
        private Double rsi;
        private Double ema21;
        private Double ema50;
        private Double macdLine;
        private Double macdSignal;
        private String btcZoneStatus;
        private boolean liquiditySweepOccurred;
        private String liquidationHeatmapStatus;
        private String predictedMovement;
        private String targetZone;
        private String altcoinGuidance;
        private String symbol;

        public Kline() {
            this.openTime = 0L; // Initialize long with 0L
            this.open = 0.0;
            this.high = 0.0;
            this.low = 0.0;
            this.close = 0.0;
            this.volume = 0.0;
            this.rsi = null;
            this.ema21 = null;
            this.ema50 = null;
            this.macdLine = null;
            this.macdSignal = null;
            this.btcZoneStatus = "N/A";
            this.liquiditySweepOccurred = false;
            this.liquidationHeatmapStatus = "N/A";
            this.predictedMovement = "N/A";
            this.targetZone = "N/A";
            this.altcoinGuidance = "N/A";
            this.symbol = "N/A";
        }

        public Kline(long openTime, double open, double high, double low, double close, double volume) { // Changed to long
            this.openTime = openTime;
            this.open = open;
            this.high = high;
            this.low = low;
            this.close = close;
            this.volume = volume;
            this.rsi = null;
            this.ema21 = null;
            this.ema50 = null;
            this.macdLine = null;
            this.macdSignal = null;
            this.btcZoneStatus = "N/A";
            this.liquiditySweepOccurred = false;
            this.liquidationHeatmapStatus = "N/A";
            this.predictedMovement = "N/A";
            this.targetZone = "N/A";
            this.altcoinGuidance = "N/A";
            this.symbol = "N/A";
        }

        // Manual getters
        public long getOpenTime() { return openTime; } // Changed to long
        public double getOpen() { return open; }
        public double getHigh() { return high; }
        public double getLow() { return low; }
        public double getClose() { return close; }
        public double getVolume() { return volume; }
        public Double getRsi() { return rsi; }
        public Double getEma21() { return ema21; }
        public Double getEma50() { return ema50; }
        public Double getMacdLine() { return macdLine; }
        public Double getMacdSignal() { return macdSignal; }
        public String getBtcZoneStatus() { return btcZoneStatus; }
        public boolean isLiquiditySweepOccurred() { return liquiditySweepOccurred; }
        public String getLiquidationHeatmapStatus() { return liquidationHeatmapStatus; }
        public String getPredictedMovement() { return predictedMovement; }
        public String getTargetZone() { return targetZone; }
        public String getAltcoinGuidance() { return altcoinGuidance; }
        public String getSymbol() { return symbol; }


        // Manual setters
        public void setOpenTime(long openTime) { this.openTime = openTime; } // Changed to long
        public void setOpen(double open) { this.open = open; }
        public void setHigh(double high) { this.high = high; }
        public void setLow(double low) { this.low = low; }
        public void setClose(double close) { this.close = close; }
        public void setVolume(double volume) { this.volume = volume; }
        public void setRsi(Double rsi) { this.rsi = rsi; }
        public void setEma21(Double ema21) { this.ema21 = ema21; }
        public void setEma50(Double ema50) { this.ema50 = ema50; }
        public void setMacdLine(Double macdLine) { this.macdLine = macdLine; }
        public void setMacdSignal(Double macdSignal) { this.macdSignal = macdSignal; }
        public void setBtcZoneStatus(String btcZoneStatus) { this.btcZoneStatus = btcZoneStatus; }
        public void setLiquiditySweepOccurred(boolean liquiditySweepOccurred) { this.liquiditySweepOccurred = liquiditySweepOccurred; }
        public void setLiquidationHeatmapStatus(String liquidationHeatmapStatus) { this.liquidationHeatmapStatus = liquidationHeatmapStatus; }
        public void setPredictedMovement(String predictedMovement) { this.predictedMovement = predictedMovement; }
        public void setTargetZone(String targetZone) { this.targetZone = targetZone; }
        public void setAltcoinGuidance(String altcoinGuidance) { this.altcoinGuidance = altcoinGuidance; }
        public void setSymbol(String symbol) { this.symbol = symbol; }

        public String toJson() {
            try {
                return objectMapper.writeValueAsString(this);
            } catch (Exception e) {
                logger.error("Error converting Kline to JSON: {}", e.getMessage(), e);
                return "{}";
            }
        }
    }

    static class ScanResult {
        private String symbol;
        private String timeframe;
        private double entry;
        private double stop_loss;
        private double take_profit_1;
        private double take_profit_2;
        private double take_profit_3;
        private String risk_to_reward;
        private int confidence_score;
        private String btc_trend;
        private String setup_type;
        private String summary;
        private String chart_link;

        public ScanResult() {}

        public ScanResult(String symbol, String timeframe, double entry, double stop_loss, double take_profit_1, double take_profit_2, double take_profit_3, String risk_to_reward, int confidence_score, String btc_trend, String setup_type, String summary, String chart_link) {
            this.symbol = symbol;
            this.timeframe = timeframe;
            this.entry = entry;
            this.stop_loss = stop_loss;
            this.take_profit_1 = take_profit_1;
            this.take_profit_2 = take_profit_2;
            this.take_profit_3 = take_profit_3;
            this.risk_to_reward = risk_to_reward;
            this.confidence_score = confidence_score;
            this.btc_trend = btc_trend;
            this.setup_type = setup_type;
            this.summary = summary;
            this.chart_link = chart_link;
        }

        // Manual getters
        public String getSymbol() { return symbol; }
        public String getTimeframe() { return timeframe; }
        public double getEntry() { return entry; }
        public double getStop_loss() { return stop_loss; }
        public double getTake_profit_1() { return take_profit_1; }
        public double getTake_profit_2() { return take_profit_2; }
        public double getTake_profit_3() { return take_profit_3; }
        public String getRisk_to_reward() { return risk_to_reward; }
        public int getConfidence_score() { return confidence_score; }
        public String getBtc_trend() { return btc_trend; }
        public String getSetup_type() { return setup_type; }
        public String getSummary() { return summary; }
        public String getChart_link() { return chart_link; }

        // Manual setters
        public void setSymbol(String symbol) { this.symbol = symbol; }
        public void setTimeframe(String timeframe) { this.timeframe = timeframe; }
        public void setEntry(double entry) { this.entry = entry; }
        public void setStop_loss(double stop_loss) { this.stop_loss = stop_loss; }
        public void setTake_profit_1(double take_profit_1) { this.take_profit_1 = take_profit_1; }
        public void setTake_profit_2(double take_profit_2) { this.take_profit_2 = take_profit_2; }
        public void setTake_profit_3(double take_profit_3) { this.take_profit_3 = take_profit_3; }
        public void setRisk_to_reward(String risk_to_reward) { this.risk_to_reward = risk_to_reward; }
        public void setConfidence_score(int confidence_score) { this.confidence_score = confidence_score; }
        public void setBtc_trend(String btc_trend) { this.btc_trend = btc_trend; }
        public void setSetup_type(String setup_type) { this.setup_type = setup_type; }
        public void setSummary(String summary) { this.summary = summary; }
        public void setChart_link(String chart_link) { this.chart_link = chart_link; }

        public String toJson() {
            try {
                return objectMapper.writeValueAsString(this);
            } catch (Exception e) {
                logger.error("Error converting ScanResult to JSON: {}", e.getMessage(), e);
                return "{}";
            }
        }
    }
}


