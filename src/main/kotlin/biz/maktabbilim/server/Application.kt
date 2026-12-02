package biz.maktabbilim.server

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import io.ktor.client.*
import io.ktor.client.call.*
import io.ktor.client.engine.cio.*
import io.ktor.client.request.*
import io.ktor.client.request.forms.*
import io.ktor.client.statement.*
import io.ktor.http.*
import io.ktor.serialization.kotlinx.json.*
import io.ktor.server.application.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.plugins.callloging.*
import io.ktor.server.plugins.contentnegotiation.*
import io.ktor.server.plugins.cors.routing.*
import io.ktor.server.request.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import io.ktor.server.websocket.*
import io.ktor.websocket.*
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.*
import java.io.File
import java.net.URI
import java.util.concurrent.TimeUnit
import java.security.KeyFactory
import java.security.SecureRandom
import java.security.Signature
import java.security.spec.PKCS8EncodedKeySpec
import java.time.Duration
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicReference
import kotlin.random.Random

@Serializable
data class HealthResponse(val status: String, val service: String, val databaseConnected: Boolean)

@Serializable
data class EduContentItem(
    val id: Long,
    val category: String,
    val grade: Int,
    val subject: String,
    val title: String,
    val tgFileId: String,
    val fileSizeMb: Double
)

@Serializable
data class CreateContentRequest(
    val category: String,
    val grade: Int,
    val subject: String,
    val title: String,
    val tgFileId: String,
    val fileSizeMb: Double = 0.0
)

@Serializable
data class ChatMessageDto(
    val id: Long = 0,
    val channelId: String,
    val senderName: String,
    val senderId: String,
    val text: String,
    val createdAt: String = "",
    val isRead: Boolean = false
)

@Serializable
data class SendMessageRequest(
    val channelId: String,
    val senderName: String,
    val senderId: String,
    val text: String
)

@Serializable
data class MarkReadRequest(
    val channelId: String,
    val userId: String,
    val lastReadId: Long
)

@Serializable
data class PresenceResponse(
    val userId: String,
    val online: Boolean,
    val lastSeenMs: Long
)

@Serializable
data class UserRegisterRequest(
    val userId: String = "",
    val name: String,
    val region: String,
    val district: String = "",
    val school: String = "",
    val grade: String = "",
    val avatar: String = "boy_01"
)

@Serializable
data class UserHeartbeatRequest(
    val userId: String,
    val region: String = ""
)

@Serializable
data class FcmTokenRequest(
    val userId: String,
    val fcmToken: String
)

@Serializable
data class UserProfileDto(
    val userId: String,
    val name: String,
    val region: String,
    val district: String,
    val school: String,
    val grade: String,
    val avatar: String,
    val online: Boolean,
    val friendshipStatus: String = "none",
    val authToken: String = ""
)

@Serializable
data class FriendRequestBody(
    val fromUserId: String,
    val toUserId: String
)

@Serializable
data class FriendRespondBody(
    val userId: String,
    val friendId: String,
    val accept: Boolean
)

@Serializable
data class FriendsOverviewResponse(
    val friends: List<UserProfileDto>,
    val incomingRequests: List<UserProfileDto>,
    val outgoingRequests: List<UserProfileDto>
)

@Serializable
data class RegionOnlineCountDto(
    val region: String,
    val onlineCount: Int
)

@Serializable
data class AiAskRequest(
    val userId: String,
    val grade: Int = 10,
    val question: String = "",
    val imageBase64: String = ""
)

@Serializable
data class AiAskResponse(
    val answer: String,
    val fromCache: Boolean,
    val boardStepsJson: String = ""
)

@Serializable
data class TtsRequest(
    val text: String,
    val userId: String = "guest"
)

@Serializable
data class TelegramFileUrlResponse(
    val downloadUrl: String
)

object DatabaseManager {
    var dataSource: HikariDataSource? = null
        private set

    fun init(rawDatabaseUrl: String?) {
        if (rawDatabaseUrl.isNullOrBlank()) {
            println("WARNING: DATABASE_URL is not set. Running without PostgreSQL persistence.")
            return
        }
        val jdbcUrl: String
        val username: String?
        val password: String?

        if (rawDatabaseUrl.startsWith("jdbc:")) {
            jdbcUrl = rawDatabaseUrl
            username = null
            password = null
        } else {
            val uri = URI(rawDatabaseUrl.replace("postgres://", "postgresql://"))
            val userInfo = uri.userInfo?.split(":", limit = 2)
            username = userInfo?.getOrNull(0)
            password = userInfo?.getOrNull(1)
            val port = if (uri.port > 0) ":${uri.port}" else ""
            val query = if (!uri.query.isNullOrBlank()) "?${uri.query}" else "?sslmode=require"
            jdbcUrl = "jdbc:postgresql://${uri.host}$port${uri.path}$query"
        }

        val config = HikariConfig().apply {
            this.jdbcUrl = jdbcUrl
            if (username != null) this.username = username
            if (password != null) this.password = password
            maximumPoolSize = 5
            minimumIdle = 1
            connectionTimeout = 10_000
        }
        dataSource = HikariDataSource(config)
        createTables()
    }

    private fun createTables() {
        val ds = dataSource ?: return
        ds.connection.use { conn ->
            conn.createStatement().use { st ->
                st.execute(
                    """
                    CREATE TABLE IF NOT EXISTS app_users (
                        user_id VARCHAR(16) PRIMARY KEY,
                        name VARCHAR(120) NOT NULL,
                        region VARCHAR(80) NOT NULL,
                        district VARCHAR(80) NOT NULL DEFAULT '',
                        school VARCHAR(120) NOT NULL DEFAULT '',
                        grade VARCHAR(32) NOT NULL DEFAULT '',
                        avatar VARCHAR(64) NOT NULL DEFAULT 'boy_01',
                        fcm_token TEXT NOT NULL DEFAULT '',
                        last_seen_ms BIGINT NOT NULL DEFAULT 0,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    );
                    """.trimIndent()
                )
                runCatching { st.execute("ALTER TABLE app_users ADD COLUMN IF NOT EXISTS fcm_token TEXT NOT NULL DEFAULT ''") }
                runCatching { st.execute("ALTER TABLE app_users ADD COLUMN IF NOT EXISTS auth_token VARCHAR(96) NOT NULL DEFAULT ''") }
                st.execute(
                    """
                    CREATE INDEX IF NOT EXISTS idx_app_users_region
                    ON app_users(region, last_seen_ms DESC);
                    """.trimIndent()
                )
                st.execute(
                    """
                    CREATE TABLE IF NOT EXISTS friendships (
                        user_a VARCHAR(16) NOT NULL,
                        user_b VARCHAR(16) NOT NULL,
                        requester_id VARCHAR(16) NOT NULL,
                        status VARCHAR(20) NOT NULL DEFAULT 'pending',
                        updated_at TIMESTAMPTZ DEFAULT NOW(),
                        PRIMARY KEY (user_a, user_b)
                    );
                    """.trimIndent()
                )
                st.execute(
                    """
                    CREATE TABLE IF NOT EXISTS edu_contents (
                        id BIGSERIAL PRIMARY KEY,
                        category VARCHAR(64) NOT NULL,
                        grade INT NOT NULL DEFAULT 0,
                        subject VARCHAR(100) NOT NULL,
                        title VARCHAR(255) NOT NULL,
                        tg_file_id VARCHAR(255) NOT NULL,
                        file_size_mb DOUBLE PRECISION DEFAULT 0.0,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    );
                    """.trimIndent()
                )
                st.execute(
                    """
                    CREATE TABLE IF NOT EXISTS chat_messages (
                        id BIGSERIAL PRIMARY KEY,
                        channel_id VARCHAR(128) NOT NULL,
                        sender_name VARCHAR(120) NOT NULL,
                        sender_id VARCHAR(120) NOT NULL,
                        text TEXT NOT NULL,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    );
                    """.trimIndent()
                )
                st.execute(
                    """
                    CREATE INDEX IF NOT EXISTS idx_chat_channel_id
                    ON chat_messages(channel_id, id DESC);
                    """.trimIndent()
                )
                st.execute(
                    """
                    CREATE INDEX IF NOT EXISTS idx_chat_created_at
                    ON chat_messages(created_at);
                    """.trimIndent()
                )
                st.execute(
                    """
                    CREATE TABLE IF NOT EXISTS channel_reads (
                        channel_id VARCHAR(128) NOT NULL,
                        user_id VARCHAR(120) NOT NULL,
                        last_read_id BIGINT NOT NULL DEFAULT 0,
                        updated_at TIMESTAMPTZ DEFAULT NOW(),
                        PRIMARY KEY (channel_id, user_id)
                    );
                    """.trimIndent()
                )
                st.execute(
                    """
                    CREATE TABLE IF NOT EXISTS ai_faq_cache (
                        id BIGSERIAL PRIMARY KEY,
                        question_norm TEXT UNIQUE NOT NULL,
                        answer TEXT NOT NULL,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    );
                    """.trimIndent()
                )
                st.execute("DELETE FROM ai_faq_cache WHERE answer LIKE 'Kechirasiz, javob olishda xatolik%'")
            }
        }
    }
}

/**
 * Pure Kotlin/Java FCM HTTP v1 Push-bildirishnoma yuboruvchi (qo'shimcha kutubxonasiz).
 */
class FcmPushSender(
    private val serviceAccountJsonRaw: String,
    private val httpClient: HttpClient,
    private val json: Json
) {
    private var projectId: String = ""
    private var clientEmail: String = ""
    private var privateKeyPem: String = ""

    @Volatile
    private var cachedToken: String? = null
    @Volatile
    private var tokenExpiresAtMs: Long = 0L

    init {
        if (serviceAccountJsonRaw.isNotBlank()) {
            runCatching {
                val obj = json.parseToJsonElement(serviceAccountJsonRaw).jsonObject
                projectId = obj["project_id"]?.jsonPrimitive?.contentOrNull ?: ""
                clientEmail = obj["client_email"]?.jsonPrimitive?.contentOrNull ?: ""
                privateKeyPem = obj["private_key"]?.jsonPrimitive?.contentOrNull ?: ""
            }
        }
    }

    val isConfigured: Boolean
        get() = projectId.isNotBlank() && clientEmail.isNotBlank() && privateKeyPem.isNotBlank()

    private suspend fun getAccessToken(): String? {
        val now = System.currentTimeMillis()
        if (cachedToken != null && now < tokenExpiresAtMs - 60_000L) {
            return cachedToken
        }
        if (!isConfigured) return null

        return runCatching {
            val nowSec = now / 1000L
            val headerJson = """{"alg":"RS256","typ":"JWT"}"""
            val claimJson = buildJsonObject {
                put("iss", clientEmail)
                put("scope", "https://www.googleapis.com/auth/firebase.messaging")
                put("aud", "https://oauth2.googleapis.com/token")
                put("iat", nowSec)
                put("exp", nowSec + 3600L)
            }.toString()

            val encoder = Base64.getUrlEncoder().withoutPadding()
            val unsignedJwt = "${encoder.encodeToString(headerJson.toByteArray())}.${encoder.encodeToString(claimJson.toByteArray())}"

            val cleanPem = privateKeyPem
                .replace("-----BEGIN PRIVATE KEY-----", "")
                .replace("-----END PRIVATE KEY-----", "")
                .replace("\\n", "")
                .replace("\n", "")
                .replace("\r", "")
                .trim()
            val keyBytes = Base64.getDecoder().decode(cleanPem)
            val privateKey = KeyFactory.getInstance("RSA").generatePrivate(PKCS8EncodedKeySpec(keyBytes))
            val sig = Signature.getInstance("SHA256withRSA").apply {
                initSign(privateKey)
                update(unsignedJwt.toByteArray(Charsets.UTF_8))
            }
            val signedJwt = "$unsignedJwt.${encoder.encodeToString(sig.sign())}"

            val resp = httpClient.submitForm(
                url = "https://oauth2.googleapis.com/token",
                formParameters = parameters {
                    append("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
                    append("assertion", signedJwt)
                }
            )
            val respObj = json.parseToJsonElement(resp.bodyAsText()).jsonObject
            val accessToken = respObj["access_token"]?.jsonPrimitive?.contentOrNull
            val expiresIn = respObj["expires_in"]?.jsonPrimitive?.longOrNull ?: 3600L
            if (!accessToken.isNullOrBlank()) {
                cachedToken = accessToken
                tokenExpiresAtMs = now + expiresIn * 1000L
            }
            accessToken
        }.getOrNull()
    }

    suspend fun sendPush(
        fcmToken: String,
        title: String,
        body: String,
        data: Map<String, String> = emptyMap()
    ) {
        if (!isConfigured || fcmToken.isBlank()) return
        val accessToken = getAccessToken() ?: return
        runCatching {
            val payload = buildJsonObject {
                putJsonObject("message") {
                    put("token", fcmToken)
                    putJsonObject("notification") {
                        put("title", title)
                        put("body", body)
                    }
                    putJsonObject("android") {
                        put("priority", "high")
                    }
                    if (data.isNotEmpty()) {
                        putJsonObject("data") {
                            for ((k, v) in data) put(k, v)
                        }
                    }
                }
            }.toString()

            httpClient.post("https://fcm.googleapis.com/v1/projects/$projectId/messages:send") {
                header(HttpHeaders.Authorization, "Bearer $accessToken")
                contentType(ContentType.Application.Json)
                setBody(payload)
            }
        }
    }
}

/**
 * Yengil va tezkor Rate Limiter (spam, bot va DDoS hujumlariga qarshi).
 */
class SimpleRateLimiter {
    private val buckets = ConcurrentHashMap<String, ArrayDeque<Long>>()

    fun allow(key: String, maxRequests: Int, windowMs: Long): Boolean {
        val now = System.currentTimeMillis()
        val deque = buckets.computeIfAbsent(key) { ArrayDeque() }
        synchronized(deque) {
            while (deque.isNotEmpty() && (now - deque.first()) > windowMs) {
                deque.removeFirst()
            }
            if (deque.size >= maxRequests) return false
            deque.addLast(now)
            return true
        }
    }

    fun cleanup() {
        val now = System.currentTimeMillis()
        val keys = buckets.keys.toList()
        for (k in keys) {
            val deque = buckets[k] ?: continue
            synchronized(deque) {
                while (deque.isNotEmpty() && (now - deque.first()) > 120_000L) {
                    deque.removeFirst()
                }
                if (deque.isEmpty()) buckets.remove(k)
            }
        }
    }
}

fun main() {
    val port = System.getenv("PORT")?.toIntOrNull() ?: 8080
    DatabaseManager.init(System.getenv("DATABASE_URL"))

    embeddedServer(Netty, port = port, host = "0.0.0.0") {
        module()
    }.start(wait = true)
}

private fun extractTextFromGeminiJson(root: JsonObject): String? {
    root["output_text"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }?.let { return it.trim() }

    root["output"]?.jsonArray?.firstOrNull()?.jsonObject?.get("text")?.jsonPrimitive?.contentOrNull
        ?.takeIf { it.isNotBlank() }?.let { return it.trim() }

    val stepsArr = root["steps"]?.jsonArray
    if (stepsArr != null) {
        for (el in stepsArr) {
            val txt = el.jsonObject["model_output"]?.jsonObject?.get("text")?.jsonPrimitive?.contentOrNull
            if (!txt.isNullOrBlank()) return txt.trim()
        }
    }

    root["candidates"]?.jsonArray?.firstOrNull()
        ?.jsonObject?.get("content")?.jsonObject
        ?.get("parts")?.jsonArray?.firstOrNull()
        ?.jsonObject?.get("text")?.jsonPrimitive?.contentOrNull
        ?.takeIf { it.isNotBlank() }?.let { return it.trim() }

    return null
}

fun Application.module() {
    val json = Json { ignoreUnknownKeys = true; encodeDefaults = true }
    val httpClient = HttpClient(CIO) {
        install(io.ktor.client.plugins.contentnegotiation.ContentNegotiation) {
            json(json)
        }
    }
    val pushScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    val botToken = System.getenv("TELEGRAM_BOT_TOKEN") ?: ""
    val adminSecret = System.getenv("ADMIN_SECRET") ?: "maktabbilim_admin_2026"
    val geminiApiKey = (System.getenv("GEMINI_API_KEY") ?: "").trim()
    val groqApiKey = (System.getenv("GROQ_API_KEY") ?: "").trim()
    val fcmSender = FcmPushSender(System.getenv("FIREBASE_SERVICE_ACCOUNT_JSON") ?: "", httpClient, json)

    val rooms = ConcurrentHashMap<String, MutableSet<WebSocketSession>>()
    val onlineUsers = ConcurrentHashMap<String, Long>()
    val lastSeenUsers = ConcurrentHashMap<String, Long>()
    val userRegions = ConcurrentHashMap<String, String>()
    val pendingDbHeartbeats = ConcurrentHashMap<String, Pair<Long, String>>()
    val userTokensCache = ConcurrentHashMap<String, String>()
    val rateLimiter = SimpleRateLimiter()
    val secureRandom = SecureRandom()

    fun generateAuthToken(): String {
        val bytes = ByteArray(32)
        secureRandom.nextBytes(bytes)
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)
    }

    fun getClientIp(call: ApplicationCall): String {
        val forwarded = call.request.headers["X-Forwarded-For"]?.split(",")?.firstOrNull()?.trim()
        return if (!forwarded.isNullOrBlank()) forwarded else call.request.local.remoteHost
    }

    fun getStoredAuthToken(userId: String): String? {
        if (userId.isBlank()) return null
        userTokensCache[userId]?.let { if (it.isNotBlank()) return it }
        val ds = DatabaseManager.dataSource ?: return null
        val dbTok = runCatching {
            ds.connection.use { conn ->
                conn.prepareStatement("SELECT auth_token FROM app_users WHERE user_id = ? LIMIT 1").use { ps ->
                    ps.setString(1, userId)
                    ps.executeQuery().use { rs ->
                        if (rs.next()) rs.getString("auth_token")?.takeIf { it.isNotBlank() } else null
                    }
                }
            }
        }.getOrNull()
        if (!dbTok.isNullOrBlank()) userTokensCache[userId] = dbTok
        return dbTok
    }

    fun isAuthorized(call: ApplicationCall, userId: String): Boolean {
        val authHeader = call.request.headers[HttpHeaders.Authorization]?.trim() ?: ""
        if (authHeader.isBlank()) {
            return false
        }
        val bearer = if (authHeader.startsWith("Bearer ", ignoreCase = true)) {
            authHeader.substring(7).trim()
        } else {
            return false
        }
        val expected = getStoredAuthToken(userId) ?: return false
        return bearer.isNotBlank() && bearer == expected
    }

    val cachedDbMapCounts = AtomicReference<Pair<Long, Map<String, Int>>?>(null)

    fun flushHeartbeatsToDb() {
        val ds = DatabaseManager.dataSource ?: return
        if (pendingDbHeartbeats.isEmpty()) return
        val snapshot = HashMap<String, Pair<Long, String>>()
        val keys = pendingDbHeartbeats.keys.toList()
        for (k in keys) {
            pendingDbHeartbeats.remove(k)?.let { snapshot[k] = it }
        }
        if (snapshot.isEmpty()) return

        runCatching {
            ds.connection.use { conn ->
                conn.prepareStatement("UPDATE app_users SET last_seen_ms = ? WHERE user_id = ?").use { psNoRegion ->
                    conn.prepareStatement("UPDATE app_users SET last_seen_ms = ?, region = ? WHERE user_id = ?").use { psWithRegion ->
                        var noRegionCount = 0
                        var withRegionCount = 0
                        for ((uid, pair) in snapshot) {
                            val (seenMs, reg) = pair
                            if (reg.isNotBlank()) {
                                psWithRegion.setLong(1, seenMs)
                                psWithRegion.setString(2, reg)
                                psWithRegion.setString(3, uid)
                                psWithRegion.addBatch()
                                withRegionCount++
                            } else {
                                psNoRegion.setLong(1, seenMs)
                                psNoRegion.setString(2, uid)
                                psNoRegion.addBatch()
                                noRegionCount++
                            }
                        }
                        if (withRegionCount > 0) psWithRegion.executeBatch()
                        if (noRegionCount > 0) psNoRegion.executeBatch()
                    }
                }
            }
        }
    }

    fun cleanupOldMessages() {
        val ds = DatabaseManager.dataSource ?: return
        runCatching {
            ds.connection.use { conn ->
                conn.createStatement().use { st ->
                    val deleted = st.executeUpdate(
                        "DELETE FROM chat_messages WHERE created_at < NOW() - INTERVAL '60 days'"
                    )
                    if (deleted > 0) {
                        println("60-day cleanup: deleted $deleted old messages.")
                    }
                }
            }
        }
    }

    // Fon vazifasi 1: Har 60 soniyada heartbeatlarni bazaga batch yozish va RAMni tozalash
    pushScope.launch {
        while (isActive) {
            delay(60_000L)
            flushHeartbeatsToDb()
            rateLimiter.cleanup()
            val cutoff = System.currentTimeMillis() - 180_000L
            for ((uid, seen) in onlineUsers) {
                if (seen < cutoff) {
                    onlineUsers.remove(uid, seen)
                }
            }
        }
    }

    // Fon vazifasi 2: Har 24 soatda 60 kundan eski chat xabarlarini tozalash
    pushScope.launch {
        delay(15_000L)
        cleanupOldMessages()
        while (isActive) {
            delay(86_400_000L)
            cleanupOldMessages()
        }
    }

    // Fon vazifasi 3: Telegram Darsliklar/Kutubxona webhookini avtomatik ulash
    if (botToken.isNotBlank()) {
        pushScope.launch {
            delay(5_000L)
            runCatching {
                val webhookUrl = "https://maktabbilim-server.onrender.com/api/v1/telegram/webhook"
                httpClient.get("https://api.telegram.org/bot$botToken/setWebhook") {
                    parameter("url", webhookUrl)
                }
                println("Telegram webhook registered: $webhookUrl")
            }
        }
    }

    suspend fun broadcastToRoom(channelId: String, payload: String, exclude: WebSocketSession? = null) {
        val targetSessions = rooms[channelId] ?: return
        for (session in targetSessions) {
            if (session != exclude) {
                runCatching { session.send(Frame.Text(payload)) }
            }
        }
    }

    suspend fun broadcastPresenceGlobal(userId: String, isOnline: Boolean, lastSeenMs: Long) {
        if (userId.isBlank()) return
        val envelope = buildJsonObject {
            put("type", "presence")
            put("userId", userId)
            put("online", isOnline)
            put("lastSeenMs", lastSeenMs)
        }.toString()
        for (channelId in rooms.keys) {
            if (channelId.contains(userId)) {
                broadcastToRoom(channelId, envelope)
            }
        }
    }

    fun getUserFcmToken(userId: String): String? {
        val ds = DatabaseManager.dataSource ?: return null
        return runCatching {
            ds.connection.use { conn ->
                conn.prepareStatement("SELECT fcm_token FROM app_users WHERE user_id = ? LIMIT 1").use { ps ->
                    ps.setString(1, userId)
                    ps.executeQuery().use { rs ->
                        if (rs.next()) rs.getString("fcm_token")?.takeIf { it.isNotBlank() } else null
                    }
                }
            }
        }.getOrNull()
    }

    fun getUserNameById(userId: String): String {
        val ds = DatabaseManager.dataSource ?: return "MaktabBilim"
        return runCatching {
            ds.connection.use { conn ->
                conn.prepareStatement("SELECT name FROM app_users WHERE user_id = ? LIMIT 1").use { ps ->
                    ps.setString(1, userId)
                    ps.executeQuery().use { rs ->
                        if (rs.next()) rs.getString("name") else "MaktabBilim"
                    }
                }
            }
        }.getOrDefault("MaktabBilim")
    }

    fun generate9DigitId(): String = (100_000_000 + Random.nextInt(900_000_000)).toString()

    fun orderedPair(u1: String, u2: String): Pair<String, String> =
        if (u1 <= u2) u1 to u2 else u2 to u1

    install(ContentNegotiation) { json(json) }
    // CallLogging CPU tejash uchun o'chirildi
    install(CORS) {
        anyHost()
        allowHeader(HttpHeaders.ContentType)
        allowHeader(HttpHeaders.Authorization)
    }
    install(WebSockets) {
        pingPeriod = Duration.ofSeconds(20)
        timeout = Duration.ofSeconds(30)
    }

    routing {
        get("/") {
            call.respond(
                HealthResponse(
                    status = "ok",
                    service = "MaktabBilim.biz Ktor Server",
                    databaseConnected = DatabaseManager.dataSource != null
                )
            )
        }

        get("/health") {
            call.respond(
                HealthResponse(
                    status = "ok",
                    service = "MaktabBilim.biz Ktor Server",
                    databaseConnected = DatabaseManager.dataSource != null
                )
            )
        }

        // 0. Foydalanuvchi 9 xonali unikal ID + Auth Token + FCM Token + Hududiy xarita
        post("/api/v1/users/register") {
            val ip = getClientIp(call)
            if (!rateLimiter.allow("reg:$ip", maxRequests = 8, windowMs = 60_000L)) {
                call.respond(HttpStatusCode.TooManyRequests, mapOf("error" to "Juda ko'p so'rov. Biroz kuting."))
                return@post
            }
            val req = call.receive<UserRegisterRequest>()
            val now = System.currentTimeMillis()
            var finalId = req.userId.filter { it.isDigit() }
            if (finalId.length != 9) {
                finalId = generate9DigitId()
            }

            var assignedToken = ""
            DatabaseManager.dataSource?.connection?.use { conn ->
                if (req.userId.isBlank()) {
                    var attempts = 0
                    while (attempts < 10) {
                        var exists = false
                        conn.prepareStatement("SELECT 1 FROM app_users WHERE user_id = ?").use { ps ->
                            ps.setString(1, finalId)
                            ps.executeQuery().use { rs -> exists = rs.next() }
                        }
                        if (!exists) break
                        finalId = generate9DigitId()
                        attempts++
                    }
                } else {
                    conn.prepareStatement("SELECT auth_token FROM app_users WHERE user_id = ? LIMIT 1").use { ps ->
                        ps.setString(1, finalId)
                        ps.executeQuery().use { rs ->
                            if (rs.next()) {
                                assignedToken = rs.getString("auth_token") ?: ""
                            }
                        }
                    }
                }

                if (assignedToken.isBlank()) {
                    assignedToken = generateAuthToken()
                }

                conn.prepareStatement(
                    """
                    INSERT INTO app_users(user_id, name, region, district, school, grade, avatar, auth_token, last_seen_ms)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (user_id) DO UPDATE SET
                        name = EXCLUDED.name,
                        region = EXCLUDED.region,
                        district = EXCLUDED.district,
                        school = EXCLUDED.school,
                        grade = EXCLUDED.grade,
                        avatar = EXCLUDED.avatar,
                        auth_token = CASE WHEN app_users.auth_token = '' THEN EXCLUDED.auth_token ELSE app_users.auth_token END,
                        last_seen_ms = EXCLUDED.last_seen_ms
                    """.trimIndent()
                ).use { ps ->
                    ps.setString(1, finalId)
                    ps.setString(2, req.name.trim())
                    ps.setString(3, req.region.trim())
                    ps.setString(4, req.district.trim())
                    ps.setString(5, req.school.trim())
                    ps.setString(6, req.grade.trim())
                    ps.setString(7, req.avatar.trim())
                    ps.setString(8, assignedToken)
                    ps.setLong(9, now)
                    ps.executeUpdate()
                }
            }
            if (assignedToken.isBlank()) assignedToken = generateAuthToken()
            userTokensCache[finalId] = assignedToken
            onlineUsers[finalId] = now
            lastSeenUsers[finalId] = now
            if (req.region.isNotBlank()) {
                userRegions[finalId] = req.region.trim()
            }
            call.respond(
                UserProfileDto(
                    userId = finalId,
                    name = req.name.trim(),
                    region = req.region.trim(),
                    district = req.district.trim(),
                    school = req.school.trim(),
                    grade = req.grade.trim(),
                    avatar = req.avatar.trim(),
                    online = true,
                    friendshipStatus = "none",
                    authToken = assignedToken
                )
            )
        }

        post("/api/v1/users/fcm-token") {
            val req = call.receive<FcmTokenRequest>()
            if (req.userId.isNotBlank() && req.fcmToken.isNotBlank()) {
                DatabaseManager.dataSource?.connection?.use { conn ->
                    conn.prepareStatement("UPDATE app_users SET fcm_token = ? WHERE user_id = ?").use { ps ->
                        ps.setString(1, req.fcmToken.trim())
                        ps.setString(2, req.userId.trim())
                        ps.executeUpdate()
                    }
                }
            }
            call.respond(HttpStatusCode.OK, mapOf("status" to "saved"))
        }

        post("/api/v1/users/offline") {
            val req = call.receive<UserHeartbeatRequest>()
            val now = System.currentTimeMillis()
            if (req.userId.isNotBlank()) {
                onlineUsers.remove(req.userId)
                pendingDbHeartbeats.remove(req.userId)
                lastSeenUsers[req.userId] = now
                DatabaseManager.dataSource?.connection?.use { conn ->
                    conn.prepareStatement("UPDATE app_users SET last_seen_ms = 0 WHERE user_id = ?").use { ps ->
                        ps.setString(1, req.userId)
                        ps.executeUpdate()
                    }
                }
                pushScope.launch {
                    broadcastPresenceGlobal(req.userId, false, now)
                }
            }
            call.respond(HttpStatusCode.OK, mapOf("status" to "offline"))
        }

        // RAM keshli heartbeat: bazaga har 60 soniyada batch bo'lib yoziladi + joyida online broadcast
        post("/api/v1/users/heartbeat") {
            val req = call.receive<UserHeartbeatRequest>()
            val now = System.currentTimeMillis()
            if (req.userId.isNotBlank()) {
                val wasOffline = (onlineUsers[req.userId] ?: 0L) == 0L
                onlineUsers[req.userId] = now
                lastSeenUsers[req.userId] = now
                val cleanRegion = req.region.trim()
                if (cleanRegion.isNotBlank()) {
                    userRegions[req.userId] = cleanRegion
                }
                pendingDbHeartbeats[req.userId] = now to cleanRegion
                if (wasOffline) {
                    pushScope.launch {
                        broadcastPresenceGlobal(req.userId, true, now)
                    }
                }
            }
            call.respond(HttpStatusCode.OK, mapOf("status" to "ok"))
        }

        get("/api/v1/users/search") {
            val ip = getClientIp(call)
            if (!rateLimiter.allow("search:$ip", maxRequests = 25, windowMs = 60_000L)) {
                call.respond(HttpStatusCode.TooManyRequests, mapOf("error" to "Qidiruv limiti oshdi, biroz kuting"))
                return@get
            }
            val queryId = call.request.queryParameters["id"]?.filter { it.isDigit() } ?: ""
            val viewerId = call.request.queryParameters["viewer_id"]?.filter { it.isDigit() } ?: ""
            if (queryId.length != 9) {
                call.respond(HttpStatusCode.BadRequest, mapOf("error" to "9 xonali ID kiriting"))
                return@get
            }
            val ds = DatabaseManager.dataSource
            if (ds == null) {
                call.respond(HttpStatusCode.NotFound, mapOf("error" to "Baza ulanmagan"))
                return@get
            }
            var found: UserProfileDto? = null
            val now = System.currentTimeMillis()
            ds.connection.use { conn ->
                conn.prepareStatement(
                    "SELECT user_id, name, region, district, school, grade, avatar, last_seen_ms FROM app_users WHERE user_id = ? LIMIT 1"
                ).use { ps ->
                    ps.setString(1, queryId)
                    ps.executeQuery().use { rs ->
                        if (rs.next()) {
                            val uid = rs.getString("user_id")
                            val dbSeen = rs.getLong("last_seen_ms")
                            val wsSeen = onlineUsers[uid] ?: 0L
                            val isOnline = (now - maxOf(dbSeen, wsSeen)) < 120_000L

                            var fStatus = "none"
                            if (viewerId.isNotBlank() && viewerId != uid) {
                                val (ua, ub) = orderedPair(viewerId, uid)
                                conn.prepareStatement(
                                    "SELECT requester_id, status FROM friendships WHERE user_a = ? AND user_b = ? LIMIT 1"
                                ).use { fps ->
                                    fps.setString(1, ua)
                                    fps.setString(2, ub)
                                    fps.executeQuery().use { frs ->
                                        if (frs.next()) {
                                            val st = frs.getString("status")
                                            val reqBy = frs.getString("requester_id")
                                            fStatus = when (st) {
                                                "accepted" -> "accepted"
                                                "pending" -> if (reqBy == viewerId) "pending_sent" else "pending_received"
                                                else -> "none"
                                            }
                                        }
                                    }
                                }
                            }

                            found = UserProfileDto(
                                userId = uid,
                                name = rs.getString("name"),
                                region = rs.getString("region"),
                                district = rs.getString("district"),
                                school = rs.getString("school"),
                                grade = rs.getString("grade"),
                                avatar = rs.getString("avatar"),
                                online = isOnline,
                                friendshipStatus = fStatus
                            )
                        }
                    }
                }
            }
            if (found != null) {
                call.respond(found!!)
            } else {
                call.respond(HttpStatusCode.NotFound, mapOf("error" to "Foydalanuvchi topilmadi"))
            }
        }

        // Do'stlik taklifini yuborish + FCM Push
        post("/api/v1/friends/request") {
            val req = call.receive<FriendRequestBody>()
            if (!isAuthorized(call, req.fromUserId.filter { it.isDigit() })) {
                call.respond(HttpStatusCode.Unauthorized, mapOf("error" to "Ruxsat rad etildi"))
                return@post
            }
            if (!rateLimiter.allow("f_req:${req.fromUserId}", maxRequests = 15, windowMs = 60_000L)) {
                call.respond(HttpStatusCode.TooManyRequests, mapOf("error" to "Juda ko'p taklif yuborildi"))
                return@post
            }
            val fromId = req.fromUserId.filter { it.isDigit() }
            val toId = req.toUserId.filter { it.isDigit() }
            if (fromId.length != 9 || toId.length != 9 || fromId == toId) {
                call.respond(HttpStatusCode.BadRequest, mapOf("error" to "Noto'g'ri ID"))
                return@post
            }
            val (ua, ub) = orderedPair(fromId, toId)
            DatabaseManager.dataSource?.connection?.use { conn ->
                conn.prepareStatement(
                    """
                    INSERT INTO friendships(user_a, user_b, requester_id, status, updated_at)
                    VALUES (?, ?, ?, 'pending', NOW())
                    ON CONFLICT (user_a, user_b) DO UPDATE SET
                        requester_id = CASE WHEN friendships.status = 'accepted' THEN friendships.requester_id ELSE EXCLUDED.requester_id END,
                        status = CASE WHEN friendships.status = 'accepted' THEN 'accepted' ELSE 'pending' END,
                        updated_at = NOW()
                    """.trimIndent()
                ).use { ps ->
                    ps.setString(1, ua)
                    ps.setString(2, ub)
                    ps.setString(3, fromId)
                    ps.executeUpdate()
                }
            }
            pushScope.launch {
                val token = getUserFcmToken(toId)
                if (token != null) {
                    val senderName = getUserNameById(fromId)
                    fcmSender.sendPush(
                        fcmToken = token,
                        title = "Yangi do'stlik taklifi",
                        body = "$senderName (ID: $fromId) sizga do'stlik taklifi yubordi",
                        data = mapOf("type" to "friend_request", "peerId" to fromId, "peerName" to senderName)
                    )
                }
            }
            call.respond(HttpStatusCode.OK, mapOf("status" to "pending_sent"))
        }

        // Do'stlik taklifini qabul qilish / rad etish + FCM Push
        post("/api/v1/friends/respond") {
            val req = call.receive<FriendRespondBody>()
            if (!isAuthorized(call, req.userId.filter { it.isDigit() })) {
                call.respond(HttpStatusCode.Unauthorized, mapOf("error" to "Ruxsat rad etildi"))
                return@post
            }
            val uid = req.userId.filter { it.isDigit() }
            val fid = req.friendId.filter { it.isDigit() }
            if (uid.length != 9 || fid.length != 9) {
                call.respond(HttpStatusCode.BadRequest, mapOf("error" to "Noto'g'ri ID"))
                return@post
            }
            val (ua, ub) = orderedPair(uid, fid)
            DatabaseManager.dataSource?.connection?.use { conn ->
                if (req.accept) {
                    conn.prepareStatement(
                        "UPDATE friendships SET status = 'accepted', updated_at = NOW() WHERE user_a = ? AND user_b = ?"
                    ).use { ps ->
                        ps.setString(1, ua)
                        ps.setString(2, ub)
                        ps.executeUpdate()
                    }
                } else {
                    conn.prepareStatement(
                        "DELETE FROM friendships WHERE user_a = ? AND user_b = ?"
                    ).use { ps ->
                        ps.setString(1, ua)
                        ps.setString(2, ub)
                        ps.executeUpdate()
                    }
                }
            }
            if (req.accept) {
                pushScope.launch {
                    val token = getUserFcmToken(fid)
                    if (token != null) {
                        val acceptorName = getUserNameById(uid)
                        fcmSender.sendPush(
                            fcmToken = token,
                            title = "Taklif qabul qilindi!",
                            body = "$acceptorName do'stlik taklifingizni qabul qildi. Endi yozishishingiz mumkin.",
                            data = mapOf("type" to "chat", "peerId" to uid, "peerName" to acceptorName)
                        )
                    }
                }
            }
            call.respond(HttpStatusCode.OK, mapOf("status" to if (req.accept) "accepted" else "rejected"))
        }

        get("/api/v1/friends/list") {
            val userId = call.request.queryParameters["user_id"]?.filter { it.isDigit() } ?: ""
            if (userId.length != 9) {
                call.respond(FriendsOverviewResponse(emptyList(), emptyList(), emptyList()))
                return@get
            }
            val ds = DatabaseManager.dataSource
            if (ds == null) {
                call.respond(FriendsOverviewResponse(emptyList(), emptyList(), emptyList()))
                return@get
            }
            val friends = mutableListOf<UserProfileDto>()
            val incoming = mutableListOf<UserProfileDto>()
            val outgoing = mutableListOf<UserProfileDto>()
            val now = System.currentTimeMillis()

            ds.connection.use { conn ->
                conn.prepareStatement(
                    """
                    SELECT f.requester_id, f.status, u.user_id, u.name, u.region, u.district, u.school, u.grade, u.avatar, u.last_seen_ms
                    FROM friendships f
                    JOIN app_users u ON u.user_id = CASE WHEN f.user_a = ? THEN f.user_b ELSE f.user_a END
                    WHERE f.user_a = ? OR f.user_b = ?
                    ORDER BY f.updated_at DESC
                    """.trimIndent()
                ).use { ps ->
                    ps.setString(1, userId)
                    ps.setString(2, userId)
                    ps.setString(3, userId)
                    ps.executeQuery().use { rs ->
                        while (rs.next()) {
                            val peerId = rs.getString("user_id")
                            val status = rs.getString("status")
                            val requester = rs.getString("requester_id")
                            val dbSeen = rs.getLong("last_seen_ms")
                            val wsSeen = onlineUsers[peerId] ?: 0L
                            val isOnline = (now - maxOf(dbSeen, wsSeen)) < 120_000L

                            val dto = UserProfileDto(
                                userId = peerId,
                                name = rs.getString("name"),
                                region = rs.getString("region"),
                                district = rs.getString("district"),
                                school = rs.getString("school"),
                                grade = rs.getString("grade"),
                                avatar = rs.getString("avatar"),
                                online = isOnline,
                                friendshipStatus = when (status) {
                                    "accepted" -> "accepted"
                                    "pending" -> if (requester == userId) "pending_sent" else "pending_received"
                                    else -> "none"
                                }
                            )
                            when (status) {
                                "accepted" -> friends.add(dto)
                                "pending" -> if (requester == userId) outgoing.add(dto) else incoming.add(dto)
                            }
                        }
                    }
                }
            }
            call.respond(FriendsOverviewResponse(friends, incoming, outgoing))
        }

        // RAM-keshli jonli xarita: bazaga faqat 30s da 1 marta murojaat qiladi, RAMdagi faollarni darhol qo'shadi
        get("/api/v1/users/map-counts") {
            val now = System.currentTimeMillis()
            val threshold = now - 120_000L

            val ramRegionCounts = HashMap<String, Int>()
            for ((uid, seenMs) in onlineUsers) {
                if (seenMs >= threshold) {
                    val reg = userRegions[uid]
                    if (!reg.isNullOrBlank()) {
                        ramRegionCounts[reg] = (ramRegionCounts[reg] ?: 0) + 1
                    }
                }
            }

            val cached = cachedDbMapCounts.get()
            val baseDbCounts: Map<String, Int> = if (cached != null && (now - cached.first) < 30_000L) {
                cached.second
            } else {
                val ds = DatabaseManager.dataSource
                if (ds == null) {
                    emptyMap()
                } else {
                    val fresh = HashMap<String, Int>()
                    runCatching {
                        ds.connection.use { conn ->
                            conn.prepareStatement(
                                "SELECT region, COUNT(*) AS cnt FROM app_users WHERE last_seen_ms >= ? GROUP BY region"
                            ).use { ps ->
                                ps.setLong(1, threshold)
                                ps.executeQuery().use { rs ->
                                    while (rs.next()) {
                                        val reg = rs.getString("region")
                                        val cnt = rs.getInt("cnt")
                                        if (!reg.isNullOrBlank()) fresh[reg] = cnt
                                    }
                                }
                            }
                        }
                    }
                    cachedDbMapCounts.set(now to fresh)
                    fresh
                }
            }

            val merged = HashMap<String, Int>(baseDbCounts)
            for ((reg, cnt) in ramRegionCounts) {
                merged[reg] = maxOf(merged[reg] ?: 0, cnt)
            }
            val result = merged.entries.map { RegionOnlineCountDto(region = it.key, onlineCount = it.value) }
            call.respond(result)
        }

        // 1. Ta'lim kontentlari (Darsliklar, Video Darslar, Kutubxona)
        get("/api/v1/content") {
            val category = call.request.queryParameters["category"] ?: "darsliklar"
            val grade = call.request.queryParameters["grade"]?.toIntOrNull()
            val ds = DatabaseManager.dataSource
            if (ds == null) {
                call.respond(emptyList<EduContentItem>())
                return@get
            }
            val items = mutableListOf<EduContentItem>()
            ds.connection.use { conn ->
                val sql = if (grade != null) {
                    "SELECT id, category, grade, subject, title, tg_file_id, file_size_mb FROM edu_contents WHERE category = ? AND grade = ? ORDER BY id DESC LIMIT 500"
                } else {
                    "SELECT id, category, grade, subject, title, tg_file_id, file_size_mb FROM edu_contents WHERE category = ? ORDER BY grade ASC, subject ASC, id DESC LIMIT 500"
                }
                conn.prepareStatement(sql).use { ps ->
                    ps.setString(1, category)
                    if (grade != null) ps.setInt(2, grade)
                    ps.executeQuery().use { rs ->
                        while (rs.next()) {
                            items.add(
                                EduContentItem(
                                    id = rs.getLong("id"),
                                    category = rs.getString("category"),
                                    grade = rs.getInt("grade"),
                                    subject = rs.getString("subject"),
                                    title = rs.getString("title"),
                                    tgFileId = rs.getString("tg_file_id"),
                                    fileSizeMb = rs.getDouble("file_size_mb")
                                )
                            )
                        }
                    }
                }
            }
            call.respond(items)
        }

        post("/api/v1/content") {
            val secret = call.request.headers["X-Admin-Secret"] ?: ""
            if (secret != adminSecret) {
                call.respond(HttpStatusCode.Unauthorized, mapOf("error" to "Ruxsat yo'q"))
                return@post
            }
            val req = call.receive<CreateContentRequest>()
            val ds = DatabaseManager.dataSource ?: return@post call.respond(
                HttpStatusCode.ServiceUnavailable,
                mapOf("error" to "Baza ulanmagan")
            )
            ds.connection.use { conn ->
                conn.prepareStatement(
                    "INSERT INTO edu_contents(category, grade, subject, title, tg_file_id, file_size_mb) VALUES (?, ?, ?, ?, ?, ?)"
                ).use { ps ->
                    ps.setString(1, req.category)
                    ps.setInt(2, req.grade)
                    ps.setString(3, req.subject)
                    ps.setString(4, req.title)
                    ps.setString(5, req.tgFileId)
                    ps.setDouble(6, req.fileSizeMb)
                    ps.executeUpdate()
                }
            }
            call.respond(HttpStatusCode.Created, mapOf("status" to "saved"))
        }

        get("/api/v1/telegram/file-url") {
            val fileId = call.request.queryParameters["file_id"]?.trim()
            if (fileId.isNullOrBlank()) {
                call.respond(HttpStatusCode.BadRequest, mapOf("error" to "file_id mavjud emas"))
                return@get
            }
            if (fileId.startsWith("https://", ignoreCase = true) || fileId.startsWith("http://", ignoreCase = true)) {
                call.respond(TelegramFileUrlResponse(downloadUrl = fileId))
                return@get
            }
            if (botToken.isBlank()) {
                call.respond(HttpStatusCode.BadRequest, mapOf("error" to "TELEGRAM_BOT_TOKEN mavjud emas"))
                return@get
            }
            val tgResp: JsonObject = httpClient.get("https://api.telegram.org/bot$botToken/getFile?file_id=$fileId").body()
            val ok = tgResp["ok"]?.jsonPrimitive?.booleanOrNull == true
            val filePath = tgResp["result"]?.jsonObject?.get("file_path")?.jsonPrimitive?.contentOrNull
            if (!ok || filePath.isNullOrBlank()) {
                call.respond(HttpStatusCode.NotFound, mapOf("error" to "Telegram fayli topilmadi"))
                return@get
            }
            val url = "https://api.telegram.org/file/bot$botToken/$filePath"
            call.respond(TelegramFileUrlResponse(downloadUrl = url))
        }

        // Telegram yopiq kanalga PDF/Video tashlanganda avtomatik bazaga saqlash
        post("/api/v1/telegram/webhook") {
            val rawBody = call.receiveText()
            runCatching {
                val update = json.parseToJsonElement(rawBody).jsonObject
                val postObj = update["channel_post"]?.jsonObject
                    ?: update["edited_channel_post"]?.jsonObject
                if (postObj != null) {
                    val doc = postObj["document"]?.jsonObject
                    val vid = postObj["video"]?.jsonObject
                    val mediaObj = doc ?: vid
                    val postText = postObj["text"]?.jsonPrimitive?.contentOrNull?.trim() ?: ""
                    if (mediaObj == null && postText.contains("https://", ignoreCase = true)) {
                        val parts = postText.split("|").map { it.trim() }.filter { it.isNotBlank() }
                        val urlPart = parts.lastOrNull { it.startsWith("https://", ignoreCase = true) }
                        if (!urlPart.isNullOrBlank()) {
                            var cat = if (urlPart.endsWith(".mp4", true) || urlPart.endsWith(".mkv", true)) "video" else "darsliklar"
                            var gradeNum = 0
                            var subjectName = "Umumiy"
                            var bookTitle = urlPart.substringAfterLast("/").substringBeforeLast(".")
                            val nonUrl = parts.filter { it != urlPart }
                            when {
                                nonUrl.size >= 4 -> {
                                    cat = nonUrl[0].lowercase()
                                    gradeNum = nonUrl[1].filter { it.isDigit() }.toIntOrNull() ?: 0
                                    subjectName = nonUrl[2]
                                    bookTitle = nonUrl[3]
                                }
                                nonUrl.size == 3 -> {
                                    gradeNum = nonUrl[0].filter { it.isDigit() }.toIntOrNull() ?: 0
                                    subjectName = nonUrl[1]
                                    bookTitle = nonUrl[2]
                                }
                                nonUrl.size == 2 -> {
                                    subjectName = nonUrl[0]
                                    bookTitle = nonUrl[1]
                                }
                                nonUrl.size == 1 -> {
                                    bookTitle = nonUrl[0]
                                }
                            }
                            DatabaseManager.dataSource?.connection?.use { conn ->
                                var exists = false
                                conn.prepareStatement("SELECT 1 FROM edu_contents WHERE tg_file_id = ? LIMIT 1").use { cps ->
                                    cps.setString(1, urlPart)
                                    cps.executeQuery().use { rs -> exists = rs.next() }
                                }
                                if (!exists) {
                                    conn.prepareStatement(
                                        "INSERT INTO edu_contents(category, grade, subject, title, tg_file_id, file_size_mb) VALUES (?, ?, ?, ?, ?, ?)"
                                    ).use { ps ->
                                        ps.setString(1, cat)
                                        ps.setInt(2, gradeNum)
                                        ps.setString(3, subjectName)
                                        ps.setString(4, bookTitle)
                                        ps.setString(5, urlPart)
                                        ps.setDouble(6, 0.0)
                                        ps.executeUpdate()
                                    }
                                    println("Telegram Webhook saved URL: [$cat] $gradeNum-sinf | $subjectName | $bookTitle")
                                }
                            }
                        }
                    } else if (mediaObj != null) {
                        val fileId = mediaObj["file_id"]?.jsonPrimitive?.contentOrNull ?: ""
                        val fileName = mediaObj["file_name"]?.jsonPrimitive?.contentOrNull ?: "Darslik.pdf"
                        val fileSizeBytes = mediaObj["file_size"]?.jsonPrimitive?.longOrNull ?: 0L
                        val sizeMb = ((fileSizeBytes / (1024.0 * 1024.0)) * 100.0).toInt() / 100.0
                        val caption = postObj["caption"]?.jsonPrimitive?.contentOrNull?.trim() ?: ""

                        if (fileId.isNotBlank()) {
                            val parts = caption.split("|").map { it.trim() }.filter { it.isNotBlank() }
                            val defaultCat = if (vid != null) "video" else "darsliklar"
                            var cat = defaultCat
                            var gradeNum = 0
                            var subjectName = "Umumiy"
                            var bookTitle = fileName.substringBeforeLast(".")

                            when {
                                parts.size >= 4 -> {
                                    cat = parts[0].lowercase()
                                    gradeNum = parts[1].filter { it.isDigit() }.toIntOrNull() ?: 0
                                    subjectName = parts[2]
                                    bookTitle = parts[3]
                                }
                                parts.size == 3 -> {
                                    cat = defaultCat
                                    gradeNum = parts[0].filter { it.isDigit() }.toIntOrNull() ?: 0
                                    subjectName = parts[1]
                                    bookTitle = parts[2]
                                }
                                parts.size == 2 -> {
                                    subjectName = parts[0]
                                    bookTitle = parts[1]
                                }
                                parts.size == 1 -> {
                                    bookTitle = parts[0]
                                }
                            }

                            DatabaseManager.dataSource?.connection?.use { conn ->
                                var exists = false
                                conn.prepareStatement("SELECT 1 FROM edu_contents WHERE tg_file_id = ? LIMIT 1").use { cps ->
                                    cps.setString(1, fileId)
                                    cps.executeQuery().use { rs -> exists = rs.next() }
                                }
                                if (!exists) {
                                    conn.prepareStatement(
                                        "INSERT INTO edu_contents(category, grade, subject, title, tg_file_id, file_size_mb) VALUES (?, ?, ?, ?, ?, ?)"
                                    ).use { ps ->
                                        ps.setString(1, cat)
                                        ps.setInt(2, gradeNum)
                                        ps.setString(3, subjectName)
                                        ps.setString(4, bookTitle)
                                        ps.setString(5, fileId)
                                        ps.setDouble(6, sizeMb)
                                        ps.executeUpdate()
                                    }
                                    println("Telegram Webhook saved: [$cat] $gradeNum-sinf | $subjectName | $bookTitle")
                                }
                            }
                        }
                    }
                }
            }
            call.respond(HttpStatusCode.OK, mapOf("ok" to true))
        }

        get("/api/v1/presence") {
            val userId = call.request.queryParameters["user_id"] ?: ""
            val now = System.currentTimeMillis()
            var lastPing = onlineUsers[userId] ?: 0L
            if (lastPing == 0L && userId.isNotBlank()) {
                DatabaseManager.dataSource?.connection?.use { conn ->
                    conn.prepareStatement("SELECT last_seen_ms FROM app_users WHERE user_id = ? LIMIT 1").use { ps ->
                        ps.setString(1, userId)
                        ps.executeQuery().use { rs ->
                            if (rs.next()) lastPing = rs.getLong(1)
                        }
                    }
                }
            }
            val isOnline = lastPing > 0L && (now - lastPing) < 120_000L
            if (!isOnline && onlineUsers.containsKey(userId)) {
                onlineUsers.remove(userId)
            }
            call.respond(
                PresenceResponse(
                    userId = userId,
                    online = isOnline,
                    lastSeenMs = maxOf(lastSeenUsers[userId] ?: 0L, lastPing)
                )
            )
        }

        get("/api/v1/messages") {
            val channelId = call.request.queryParameters["channel_id"] ?: "global_chat"
            val viewerId = call.request.queryParameters["viewer_id"] ?: ""
            val limit = (call.request.queryParameters["limit"]?.toIntOrNull() ?: 30).coerceIn(1, 100)
            val ds = DatabaseManager.dataSource
            if (ds == null) {
                call.respond(emptyList<ChatMessageDto>())
                return@get
            }
            val list = mutableListOf<ChatMessageDto>()
            ds.connection.use { conn ->
                var maxPeerReadId = 0L
                if (viewerId.isNotBlank()) {
                    conn.prepareStatement(
                        "SELECT COALESCE(MAX(last_read_id), 0) FROM channel_reads WHERE channel_id = ? AND user_id <> ?"
                    ).use { ps ->
                        ps.setString(1, channelId)
                        ps.setString(2, viewerId)
                        ps.executeQuery().use { rs ->
                            if (rs.next()) maxPeerReadId = rs.getLong(1)
                        }
                    }
                }
                conn.prepareStatement(
                    "SELECT id, channel_id, sender_name, sender_id, text, created_at FROM chat_messages WHERE channel_id = ? ORDER BY id DESC LIMIT ?"
                ).use { ps ->
                    ps.setString(1, channelId)
                    ps.setInt(2, limit)
                    ps.executeQuery().use { rs ->
                        while (rs.next()) {
                            val msgId = rs.getLong("id")
                            val senderId = rs.getString("sender_id")
                            val isReadByPeer = viewerId.isNotBlank() && senderId == viewerId && msgId <= maxPeerReadId
                            list.add(
                                ChatMessageDto(
                                    id = msgId,
                                    channelId = rs.getString("channel_id"),
                                    senderName = rs.getString("sender_name"),
                                    senderId = senderId,
                                    text = rs.getString("text"),
                                    createdAt = rs.getString("created_at") ?: "",
                                    isRead = isReadByPeer
                                )
                            )
                        }
                    }
                }
            }
            call.respond(list.reversed())
        }

        // Xabar yuborish + WebSocket + FCM Push
        post("/api/v1/messages") {
            val req = call.receive<SendMessageRequest>()
            if (!isAuthorized(call, req.senderId)) {
                call.respond(HttpStatusCode.Unauthorized, mapOf("error" to "Ruxsat rad etildi"))
                return@post
            }
            if (!rateLimiter.allow("msg_sec:${req.senderId}", maxRequests = 5, windowMs = 1_000L) || !rateLimiter.allow("msg_min:${req.senderId}", maxRequests = 60, windowMs = 60_000L)) {
                call.respond(HttpStatusCode.TooManyRequests, mapOf("error" to "Xabar yuborish juda tez. Biroz kuting."))
                return@post
            }
            if (req.text.isBlank()) {
                call.respond(HttpStatusCode.BadRequest, mapOf("error" to "Bo'sh xabar"))
                return@post
            }
            var savedId = 0L
            var createdAtStr = ""
            DatabaseManager.dataSource?.connection?.use { conn ->
                conn.prepareStatement(
                    "INSERT INTO chat_messages(channel_id, sender_name, sender_id, text) VALUES (?, ?, ?, ?) RETURNING id, created_at"
                ).use { ps ->
                    ps.setString(1, req.channelId)
                    ps.setString(2, req.senderName)
                    ps.setString(3, req.senderId)
                    ps.setString(4, req.text.trim())
                    ps.executeQuery().use { rs ->
                        if (rs.next()) {
                            savedId = rs.getLong(1)
                            createdAtStr = rs.getString(2) ?: ""
                        }
                    }
                }
            }
            val dto = ChatMessageDto(
                id = savedId,
                channelId = req.channelId,
                senderName = req.senderName,
                senderId = req.senderId,
                text = req.text.trim(),
                createdAt = createdAtStr,
                isRead = false
            )
            val wsEnvelope = buildJsonObject {
                put("type", "message")
                put("id", dto.id)
                put("channelId", dto.channelId)
                put("senderName", dto.senderName)
                put("senderId", dto.senderId)
                put("text", dto.text)
                put("createdAt", dto.createdAt)
            }.toString()
            broadcastToRoom(req.channelId, wsEnvelope)

            // Agar 1-ga-1 DM kanali bo'lsa (dm_ID1_ID2), qabul qiluvchiga FCM Push yuborish
            if (req.channelId.startsWith("dm_")) {
                val parts = req.channelId.split("_")
                val recipientId = parts.drop(1).firstOrNull { it != req.senderId && it.length == 9 }
                if (recipientId != null) {
                    pushScope.launch {
                        val token = getUserFcmToken(recipientId)
                        if (token != null) {
                            fcmSender.sendPush(
                                fcmToken = token,
                                title = req.senderName,
                                body = dto.text,
                                data = mapOf(
                                    "type" to "chat",
                                    "peerId" to req.senderId,
                                    "peerName" to req.senderName
                                )
                            )
                        }
                    }
                }
            }

            call.respond(HttpStatusCode.Created, dto)
        }

        post("/api/v1/messages/read") {
            val req = call.receive<MarkReadRequest>()
            DatabaseManager.dataSource?.connection?.use { conn ->
                conn.prepareStatement(
                    """
                    INSERT INTO channel_reads(channel_id, user_id, last_read_id, updated_at)
                    VALUES (?, ?, ?, NOW())
                    ON CONFLICT (channel_id, user_id)
                    DO UPDATE SET
                        last_read_id = GREATEST(channel_reads.last_read_id, EXCLUDED.last_read_id),
                        updated_at = NOW()
                    """.trimIndent()
                ).use { ps ->
                    ps.setString(1, req.channelId)
                    ps.setString(2, req.userId)
                    ps.setLong(3, req.lastReadId)
                    ps.executeUpdate()
                }
            }
            val wsEnvelope = buildJsonObject {
                put("type", "read_receipt")
                put("channelId", req.channelId)
                put("userId", req.userId)
                put("lastReadId", req.lastReadId)
            }.toString()
            broadcastToRoom(req.channelId, wsEnvelope)
            call.respond(HttpStatusCode.OK, mapOf("status" to "ok"))
        }

        webSocket("/ws/chat/{channelId}") {
            val channelId = call.parameters["channelId"] ?: "global_chat"
            val userId = call.request.queryParameters["userId"] ?: ""
            val set = rooms.computeIfAbsent(channelId) { ConcurrentHashMap.newKeySet() }
            set.add(this)

            if (userId.isNotBlank()) {
                val now = System.currentTimeMillis()
                onlineUsers[userId] = now
                lastSeenUsers[userId] = now
                val presenceOn = buildJsonObject {
                    put("type", "presence")
                    put("userId", userId)
                    put("online", true)
                    put("lastSeenMs", now)
                }.toString()
                broadcastToRoom(channelId, presenceOn, exclude = this)
            }

            try {
                for (frame in incoming) {
                    if (frame is Frame.Text) {
                        val raw = frame.readText()
                        if (userId.isNotBlank()) {
                            val now = System.currentTimeMillis()
                            onlineUsers[userId] = now
                            lastSeenUsers[userId] = now
                        }
                        val type = runCatching {
                            json.parseToJsonElement(raw).jsonObject["type"]?.jsonPrimitive?.contentOrNull
                        }.getOrNull()

                        if (type != "ping") {
                            broadcastToRoom(channelId, raw, exclude = this)
                        }
                    }
                }
            } finally {
                set.remove(this)
            }
        }

        // 5. AI Repetitor (Groq Qwen 3.8 27B: Matn + Rasm + Jonli Doska qadamlari)
        post("/api/v1/ai/ask") {
            val req = call.receive<AiAskRequest>()
            if (!rateLimiter.allow("ai:${req.userId}", maxRequests = 12, windowMs = 60_000L)) {
                call.respond(AiAskResponse("Juda ko'p so'rov yuborildi. Biroz kutib qayta urinib ko'ring.", false))
                return@post
            }

            val cleanQuestion = req.question.trim()
            val hasImage = req.imageBase64.isNotBlank()
            val norm = cleanQuestion.lowercase()
            if (norm.isBlank() && !hasImage) {
                call.respond(HttpStatusCode.BadRequest, mapOf("error" to "Savol yoki rasm yuboring"))
                return@post
            }

            // Faqat matnli savollar uchun Supabase FAQ keshini tekshirish (0 xarajat)
            if (!hasImage && norm.isNotBlank()) {
                DatabaseManager.dataSource?.connection?.use { conn ->
                    conn.prepareStatement("SELECT answer FROM ai_faq_cache WHERE question_norm = ? LIMIT 1").use { ps ->
                        ps.setString(1, norm)
                        ps.executeQuery().use { rs ->
                            if (rs.next()) {
                                val cached = rs.getString("answer")
                                if (!cached.startsWith("Kechirasiz") && !cached.startsWith("AI ")) {
                                    call.respond(AiAskResponse(answer = cached, fromCache = true))
                                    return@post
                                }
                            }
                        }
                    }
                }
            }

            if (groqApiKey.isBlank() && geminiApiKey.isBlank()) {
                call.respond(
                    AiAskResponse(
                        answer = "AI Repetitor sozlanmoqda (serverda GROQ_API_KEY kiritilmagan).",
                        fromCache = false
                    )
                )
                return@post
            }

            val systemPrompt = """
                Sen O'zbekiston maktablarining ${req.grade}-sinf o'quvchilari uchun mehribon, kuchli ustoz AI Repetitorsan (MaktabBilim.biz).
                Faqat sof o'zbek tilida, sodda, tushunarli va bosqichma-bosqich tushuntir.
                Javobingni o'qituvchi doskaga yozayotgandek aniq qadamlarga bo'l:
                1) Berilgan shart / formula
                2) Yechish bosqichlari (qisqa va aniq)
                3) Yakuniy javob
                Agar chizma/geometriya bo'lsa, oxirida qisqa [CHIZMA: ...] izohini ham qo'shishing mumkin (masalan: [CHIZMA: uchburchak a=3 b=4 c=5] yoki [CHIZMA: aylana r=5] yoki [CHIZMA: kvadrat a=6]).
                Murakkab LaTeX belgilarisiz oddiy tushunarli matematik belgilar (×, ÷, ², √) bilan yoz.
            """.trimIndent()

            val userPromptText = if (cleanQuestion.isNotBlank()) cleanQuestion else "Rasmdagi misol yoki topshiriqni o'qib, doskada qadam-baqadam yechib tushuntirib ber."

            var finalAnswer: String? = null
            var lastError = ""

            // 1-asosiy: Groq Qwen 3.8 27B (Matn + Vision)
            if (groqApiKey.isNotBlank()) {
                val modelsToTry = if (hasImage) listOf("qwen/qwen3.8-27b") else listOf("qwen/qwen3.8-27b", "openai/gpt-oss-120b")
                for (modelName in modelsToTry) {
                    try {
                        val groqBody = buildJsonObject {
                            put("model", modelName)
                            put("temperature", 0.5)
                            put("max_tokens", 1400)
                            if (modelName.contains("qwen")) {
                                put("reasoning_format", "hidden")
                            }
                            putJsonArray("messages") {
                                addJsonObject {
                                    put("role", "system")
                                    put("content", systemPrompt)
                                }
                                addJsonObject {
                                    put("role", "user")
                                    if (hasImage) {
                                        putJsonArray("content") {
                                            addJsonObject {
                                                put("type", "text")
                                                put("text", userPromptText)
                                            }
                                            addJsonObject {
                                                put("type", "image_url")
                                                putJsonObject("image_url") {
                                                    val dataUrl = if (req.imageBase64.startsWith("data:")) {
                                                        req.imageBase64
                                                    } else {
                                                        "data:image/jpeg;base64,${req.imageBase64}"
                                                    }
                                                    put("url", dataUrl)
                                                }
                                            }
                                        }
                                    } else {
                                        put("content", userPromptText)
                                    }
                                }
                            }
                        }

                        val resp = httpClient.post("https://api.groq.com/openai/v1/chat/completions") {
                            header(HttpHeaders.Authorization, "Bearer $groqApiKey")
                            contentType(ContentType.Application.Json)
                            setBody(groqBody.toString())
                        }
                        val rawText = resp.bodyAsText()
                        if (resp.status.isSuccess()) {
                            val parsed = json.parseToJsonElement(rawText).jsonObject["choices"]
                                ?.jsonArray?.firstOrNull()
                                ?.jsonObject?.get("message")?.jsonObject?.get("content")
                                ?.jsonPrimitive?.contentOrNull?.trim()
                            if (!parsed.isNullOrBlank()) {
                                finalAnswer = parsed
                                break
                            }
                        } else {
                            lastError += "[groq/$modelName ${resp.status.value}] "
                        }
                    } catch (e: Exception) {
                        lastError += "[groq/$modelName: ${e.message}] "
                    }
                }
            }

            // 2-zaxira: Gemini (agar Groq band bo'lsa)
            if (finalAnswer == null && geminiApiKey.isNotBlank() && !hasImage) {
                for (modelName in listOf("gemini-3.6-flash", "gemini-3.5-flash-lite")) {
                    try {
                        val interBody = buildJsonObject {
                            put("model", modelName)
                            put("input", "$systemPrompt\n\nSavol: $userPromptText")
                        }
                        val httpResp = httpClient.post("https://generativelanguage.googleapis.com/v1beta/interactions?key=$geminiApiKey") {
                            contentType(ContentType.Application.Json)
                            setBody(interBody.toString())
                        }
                        val rawText = httpResp.bodyAsText()
                        if (httpResp.status.isSuccess()) {
                            val parsed = extractTextFromGeminiJson(json.parseToJsonElement(rawText).jsonObject)
                            if (!parsed.isNullOrBlank()) {
                                finalAnswer = parsed
                                break
                            }
                        } else {
                            lastError += "[gemini/$modelName ${httpResp.status.value}] "
                        }
                    } catch (e: Exception) {
                        lastError += "[gemini/$modelName: ${e.message}] "
                    }
                }
            }

            val resolvedAnswer = finalAnswer
            if (resolvedAnswer != null) {
                if (!hasImage && norm.isNotBlank()) {
                    DatabaseManager.dataSource?.connection?.use { conn ->
                        conn.prepareStatement(
                            "INSERT INTO ai_faq_cache(question_norm, answer) VALUES (?, ?) ON CONFLICT (question_norm) DO UPDATE SET answer = EXCLUDED.answer"
                        ).use { ps ->
                            ps.setString(1, norm)
                            ps.setString(2, resolvedAnswer)
                            ps.executeUpdate()
                        }
                    }
                }
                call.respond(AiAskResponse(answer = resolvedAnswer, fromCache = false))
            } else {
                println("AI ERROR: $lastError")
                call.respond(
                    AiAskResponse(
                        answer = "AI javobida vaqtinchalik xatolik: $lastError",
                        fromCache = false
                    )
                )
            }
        }

        // 6. O'zbekcha tiniq adabiy ayol ovozi: uz-UZ-MadinaNeural (MP3)
        post("/api/v1/ai/tts") {
            val req = call.receive<TtsRequest>()
            if (!rateLimiter.allow("tts:${req.userId}", maxRequests = 20, windowMs = 60_000L)) {
                call.respond(HttpStatusCode.TooManyRequests, mapOf("error" to "Juda ko'p ovoz so'rovi"))
                return@post
            }
            val clean = req.text
                .replace(Regex("\\[CHIZMA:.*?]", RegexOption.IGNORE_CASE), "")
                .replace("**", "")
                .replace("1)", "Birinchi qadam.")
                .replace("2)", "Ikkinchi qadam.")
                .replace("3)", "Uchinchi qadam.")
                .replace("×", " ko‘paytiruv ")
                .replace("÷", " bo‘luv ")
                .replace("=", " teng ")
                .replace("+", " qo‘shuv ")
                .replace("²", " kvadrat ")
                .replace("√", " ildiz ostida ")
                .replace(Regex("\\s+"), " ")
                .trim()
                .take(1200)

            if (clean.isBlank()) {
                call.respond(HttpStatusCode.BadRequest, mapOf("error" to "Matn bo'sh"))
                return@post
            }

            val tmpFile = File.createTempFile("madina_tts_", ".mp3")
            try {
                val pb = ProcessBuilder(
                    "edge-tts",
                    "--voice", "uz-UZ-MadinaNeural",
                    "--rate=+4%",
                    "--pitch=+2Hz",
                    "--text", clean,
                    "--write-media", tmpFile.absolutePath
                )
                pb.redirectErrorStream(true)
                val proc = pb.start()
                val finished = proc.waitFor(20, TimeUnit.SECONDS)
                if (finished && proc.exitValue() == 0 && tmpFile.exists() && tmpFile.length() > 100L) {
                    val bytes = tmpFile.readBytes()
                    call.respondBytes(bytes, ContentType.Audio.MPEG)
                } else {
                    val errLog = runCatching { proc.inputStream.bufferedReader().readText().take(200) }.getOrDefault("")
                    if (!finished) proc.destroyForcibly()
                    call.respond(HttpStatusCode.ServiceUnavailable, mapOf("error" to "TTS xato: $errLog"))
                }
            } finally {
                runCatching { tmpFile.delete() }
            }
        }
    }
}
