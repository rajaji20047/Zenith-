package com.music.zenith.data.sources.addon

import android.content.Intent
import com.music.zenith.data.Http
import com.music.zenith.data.TrackLog
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.withContext
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.io.File
import java.security.MessageDigest
import java.security.SecureRandom
import java.text.SimpleDateFormat
import java.time.Instant
import java.util.Date
import java.util.Locale
import java.util.TimeZone
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import kotlin.io.path.createTempFile

/**
 * The signed session behind the Sonora Hi-Res addon.
 *
 * A port of the signed-session client Mornye's utilities extension carries
 * (`mornyeapp/Mornye-Extension`, `utilities.sflx`, `signed_session_mobile.py`,
 * LGPL-3.0), scoped to the one gateway Sonora's own extension declares.
 * The flow, exactly as that client runs it:
 *
 *   1. `bootstrap()` — `GET {base}/mornye/lossless/bootstrap?install_id=…&app_version=…`.
 *      Either a session comes straight back, or a challenge: a `challenge_id`
 *      and an `auth_url` on Sonora's verify page.
 *   2. The listener completes the check in a browser — ads plus a Turnstile
 *      human check — and the page redirects to `mornye://session-grant?grant=…`.
 *      That grant is exchanged here for a session. The verify call itself is
 *      deliberately never replicated: the page's request carries a
 *      `cf_clearance` cookie a plain HTTP client cannot obtain.
 *   3. Every later request is HMAC-signed with the session secret
 *      (`SPOTIFLAC-HMAC-V1`, `X-Sig-*` headers, 300-second window).
 *
 * The pass lasts six hours free, a week for supporters. The extension's
 * manifest declares no refresh endpoint, so an expired session means
 * verifying again rather than a silent renewal. The secret lives in one
 * app-private file beside the install id, owner-only, the way the Python
 * client keeps it at 0600.
 *
 * This is the legitimate flow, not a way around it: without a pass the
 * gateway answers 401, and nothing here forges, replays or skips the check.
 */
object SonoraSession {

    private const val TAG = "Zenith"

    /** The gateway Sonora's extension declares. */
    const val BASE_URL = "https://api.sonora.shehriyar.ink"

    private const val NAMESPACE = "sonora-lossless"
    private const val APP_VERSION = "ext-1.0"
    private const val PLATFORM = "extension"
    private const val SCHEME_LABEL = "SPOTIFLAC-HMAC-V1"
    private const val HEADER_PREFIX = "X-Sig-"
    private const val WINDOW_SECONDS = 300L
    private const val BOOTSTRAP_PATH = "/mornye/lossless/bootstrap"
    private const val EXCHANGE_PATH = "/mornye/lossless/session/exchange"
    private const val SESSION_FILE_NAME = "sonora-session.json"

    /** The string the gateway's own client identifies itself with. */
    private const val USER_AGENT = "SpotiFLAC-Mobile/ext-1.0"

    private val json = Json {
        isLenient = true
        ignoreUnknownKeys = true
        explicitNulls = false
        coerceInputValues = true
    }

    /** What the Sources screen shows for the Sonora source. */
    sealed interface SonoraAuthState {
        /** Nothing is known yet — the file has not been read, or no pass was ever asked for. */
        data object Unknown : SonoraAuthState

        /** No live session, and no check URL in hand yet. */
        data object Unauthenticated : SonoraAuthState

        /** The check is waiting at [authUrl]. */
        data class NeedsVerification(val authUrl: String) : SonoraAuthState

        /** A live session, until [expiresAt] (ISO-8601). */
        data class Authenticated(val expiresAt: String) : SonoraAuthState
    }

    /** A search or stream that cannot run until the listener completes the check. */
    class SonoraNeedsVerification(val authUrl: String?) :
        Exception("Sonora needs verification${authUrl?.let { " — $it" } ?: ""}")

    sealed interface BootstrapResult {
        data object SessionReady : BootstrapResult
        data class NeedsVerification(val authUrl: String) : BootstrapResult
    }

    sealed interface SignedResult {
        data class Ok(val body: String) : SignedResult
        data class Http(val code: Int, val body: String, val retryAfter: String?) : SignedResult
    }

    private val _state = MutableStateFlow<SonoraAuthState>(SonoraAuthState.Unknown)
    val state: StateFlow<SonoraAuthState> = _state.asStateFlow()

    /**
     * Bumped whenever the session changes, so an addon client caching by
     * request can tell a search from before the check apart from one after
     * it. A stale empty answer from the unverified period must not outlive
     * the pass that makes the same question answerable.
     */
    @Volatile
    var epoch: Long = 0L
        private set

    private var filesDir: File? = null
    private var installId: String = ""
    private var sessionId: String? = null
    private var sessionSecret: String? = null
    private var expiresAt: String? = null

    /** Called once from the Application, before anything asks for a session. */
    fun init(dir: File) {
        filesDir = dir
        load()
    }

    // ── Persistence ─────────────────────────────────────────────────────

    @Serializable
    private data class SonoraSessionRecord(
        @SerialName("install_id") val installId: String = "",
        @SerialName("session_id") val sessionId: String? = null,
        @SerialName("session_secret") val sessionSecret: String? = null,
        @SerialName("expires_at") val expiresAt: String? = null,
    )

    private fun sessionFile(): File? = filesDir?.let { File(it, SESSION_FILE_NAME) }

    private fun load() {
        val file = sessionFile()
        val record = file?.takeIf { it.exists() }?.let {
            runCatching { json.decodeFromString<SonoraSessionRecord>(it.readText()) }.getOrNull()
        }
        installId = record?.installId
            ?.takeIf { it.length == 32 && it.all { c -> c in '0'..'9' || c in 'a'..'f' } }
            ?: newInstallId()
        sessionId = record?.sessionId
        sessionSecret = record?.sessionSecret
        expiresAt = record?.expiresAt
        _state.value = if (isAuthenticated()) {
            SonoraAuthState.Authenticated(expiresAt.orEmpty())
        } else {
            SonoraAuthState.Unauthenticated
        }
        if (record == null || record.installId != installId) save()
    }

    private fun save() {
        val file = sessionFile() ?: return
        val record = SonoraSessionRecord(installId, sessionId, sessionSecret, expiresAt)
        runCatching {
            val tmp = createTempFile(file.parentFile?.toPath(), ".${file.name}.", ".tmp").toFile()
            try {
                tmp.writeText(json.encodeToString(record))
                // Owner-only, the way the reference client writes it at 0600:
                // the secret in this file signs every request.
                tmp.setReadable(false, false)
                tmp.setReadable(true, true)
                tmp.setWritable(false, false)
                tmp.setWritable(true, true)
                tmp.setExecutable(false, false)
                tmp.renameTo(file)
            } catch (failure: Exception) {
                tmp.delete()
                throw failure
            }
        }.onFailure {
            TrackLog.w(TAG, "Sonora session could not be saved: ${it.message}")
        }
    }

    private fun newInstallId(): String {
        val bytes = ByteArray(16).also { SecureRandom().nextBytes(it) }
        return bytes.joinToString("") { "%02x".format(it) }
    }

    /** Drops the session but keeps the install id, so the next check is a renewal, not a new device. */
    fun clearSession() {
        sessionId = null
        sessionSecret = null
        expiresAt = null
        epoch++
        _state.value = SonoraAuthState.Unauthenticated
        save()
    }

    /** Drops everything, including the install id. */
    fun clear() {
        clearSession()
        installId = newInstallId()
        sessionFile()?.delete()
        save()
    }

    // ── Session state ───────────────────────────────────────────────────

    private fun isAuthenticated(): Boolean {
        val id = sessionId
        val secret = sessionSecret
        val exp = expiresAt?.let { runCatching { Instant.parse(it) }.getOrNull() }
        return id != null && secret != null && exp != null && Instant.now().isBefore(exp)
    }

    /**
     * The URL the listener must open to get a pass, or null when no check is
     * needed. Runs a bootstrap when nothing is known yet, so the button that
     * calls this never has to know whether a challenge is already waiting.
     */
    suspend fun verificationUrl(): String? = withContext(Dispatchers.IO) {
        when (val current = _state.value) {
            is SonoraAuthState.NeedsVerification -> current.authUrl
            is SonoraAuthState.Authenticated -> null
            else -> when (val result = runCatching { bootstrap() }.getOrNull()) {
                is BootstrapResult.NeedsVerification -> result.authUrl
                else -> null
            }
        }
    }

    // ── Bootstrap / exchange ────────────────────────────────────────────

    /**
     * Starts (or resumes) the verification flow.
     *
     * A session for this install id comes straight back when the gateway
     * already holds one; otherwise a challenge URL the listener must open.
     * Throws [AddonUnavailable] when the gateway itself cannot be reached.
     */
    suspend fun bootstrap(): BootstrapResult = withContext(Dispatchers.IO) {
        val url = "$BASE_URL$BOOTSTRAP_PATH?install_id=$installId&app_version=$APP_VERSION"
        val request = Request.Builder().url(url)
            .header("Accept", "application/json")
            .header("User-Agent", USER_AGENT)
            .build()
        val payload = Http.client.newCall(request).execute().use { response ->
            val body = response.body?.string().orEmpty()
            if (!response.isSuccessful) {
                throw AddonUnavailable("Sonora answered HTTP ${response.code}")
            }
            body
        }
        val obj = runCatching { json.parseToJsonElement(payload) as? JsonObject }.getOrNull()
            ?: throw AddonException("Sonora answered with unreadable JSON")
        val newSessionId = (obj["session_id"] as? JsonPrimitive)?.content?.takeIf { it.isNotBlank() }
        val newSecret = (obj["session_secret"] as? JsonPrimitive)?.content?.takeIf { it.isNotBlank() }
        val newExpires = (obj["expires_at"] as? JsonPrimitive)?.content?.takeIf { it.isNotBlank() }
        if (newSessionId != null && newSecret != null && newExpires != null) {
            sessionId = newSessionId
            sessionSecret = newSecret
            expiresAt = newExpires
            epoch++
            _state.value = SonoraAuthState.Authenticated(newExpires)
            save()
            return@withContext BootstrapResult.SessionReady
        }
        val authUrl = (obj["auth_url"] as? JsonPrimitive)?.content?.takeIf { it.isNotBlank() }
            ?: (obj["challenge_url"] as? JsonPrimitive)?.content?.takeIf { it.isNotBlank() }
            ?: throw AddonException("Sonora answered with neither a session nor a check")
        _state.value = SonoraAuthState.NeedsVerification(authUrl)
        BootstrapResult.NeedsVerification(authUrl)
    }

    /**
     * Exchanges a grant from the verify page for a session.
     *
     * Returns false rather than throwing when the exchange is refused, so the
     * caller can say so plainly instead of treating a bad grant as a crash.
     */
    suspend fun exchangeGrant(grant: String): Boolean = withContext(Dispatchers.IO) {
        val trimmed = grant.trim()
        if (trimmed.isEmpty()) return@withContext false
        val bodyJson = json.encodeToString(
            mapOf(
                "grant" to trimmed,
                "install_id" to installId,
                "app_version" to APP_VERSION,
                "platform" to PLATFORM,
            ),
        )
        val request = Request.Builder().url("$BASE_URL$EXCHANGE_PATH")
            .post(bodyJson.toRequestBody("application/json".toMediaType()))
            .header("Accept", "application/json")
            .header("User-Agent", USER_AGENT)
            .build()
        val payload = runCatching {
            Http.client.newCall(request).execute().use { response ->
                val body = response.body?.string().orEmpty()
                if (!response.isSuccessful) {
                    TrackLog.w(TAG, "Sonora grant exchange refused — HTTP ${response.code}: ${body.take(200)}")
                    return@withContext false
                }
                body
            }
        }.getOrElse {
            TrackLog.w(TAG, "Sonora grant exchange failed: ${it.message}")
            return@withContext false
        }
        val obj = runCatching { json.parseToJsonElement(payload) as? JsonObject }.getOrNull()
        val newSessionId = obj?.let { (it["session_id"] as? JsonPrimitive)?.content?.takeIf { s -> s.isNotBlank() } }
        val newSecret = obj?.let { (it["session_secret"] as? JsonPrimitive)?.content?.takeIf { s -> s.isNotBlank() } }
        val newExpires = obj?.let { (it["expires_at"] as? JsonPrimitive)?.content?.takeIf { s -> s.isNotBlank() } }
        if (newSessionId == null || newSecret == null || newExpires == null) {
            TrackLog.w(TAG, "Sonora grant exchange answered without a session")
            return@withContext false
        }
        sessionId = newSessionId
        sessionSecret = newSecret
        expiresAt = newExpires
        epoch++
        _state.value = SonoraAuthState.Authenticated(newExpires)
        save()
        true
    }

    // ── Signed requests ─────────────────────────────────────────────────

    /**
     * A signed GET, with the session ensured first.
     *
     * A gateway 401/428 clears the session and bootstraps again: a fresh
     * session retries the request once, a new challenge throws
     * [SonoraNeedsVerification] with its URL. A 401 the gateway did not
     * attribute to itself is not a dead session — but there is no provider
     * layer behind this gateway, so any 401 here is the gateway's.
     */
    suspend fun signedGet(pathWithQuery: String): SignedResult = withContext(Dispatchers.IO) {
        ensureSession()
        val first = signedGetOnce(pathWithQuery)
        if (first is SignedResult.Http && (first.code == 401 || first.code == 428) && first.isGatewayEnvelope()) {
            TrackLog.d(TAG, "Sonora session refused (HTTP ${first.code}); re-bootstrapping")
            clearSession()
            return@withContext when (val boot = bootstrap()) {
                is BootstrapResult.SessionReady -> signedGetOnce(pathWithQuery)
                is BootstrapResult.NeedsVerification -> throw SonoraNeedsVerification(boot.authUrl)
            }
        }
        first
    }

    private suspend fun ensureSession() {
        if (isAuthenticated()) return
        when (val boot = bootstrap()) {
            is BootstrapResult.SessionReady -> Unit
            is BootstrapResult.NeedsVerification -> throw SonoraNeedsVerification(boot.authUrl)
        }
    }

    private fun signedGetOnce(pathWithQuery: String): SignedResult {
        val headers = signHeaders("GET", pathWithQuery, ByteArray(0))
        val builder = Request.Builder().url("$BASE_URL$pathWithQuery")
            .header("Accept", "application/json")
            .header("User-Agent", USER_AGENT)
        headers.forEach { (name, value) -> builder.header(name, value) }
        return Http.client.newCall(builder.build()).execute().use { response ->
            val body = response.body?.string().orEmpty()
            if (response.isSuccessful) {
                SignedResult.Ok(body)
            } else {
                SignedResult.Http(response.code, body, response.header("Retry-After"))
            }
        }
    }

    /** Whether this refusal came from the gateway's own envelope, rather than a provider behind it. */
    private fun SignedResult.Http.isGatewayEnvelope(): Boolean {
        val obj = runCatching { json.parseToJsonElement(body) as? JsonObject }.getOrNull()
            ?: return false
        return (obj["ok"] as? JsonPrimitive)?.booleanOrNull == false
    }

    /**
     * The HMAC signing, exactly as the reference client computes it.
     *
     * A rolling key per 300-second window — `HMAC(secret, "window:session_id")`,
     * base64url without padding — signs the line-joined input
     * `scheme / method / path / (blank) / body-sha256 / timestamp / nonce /
     * session-id / app-version / platform`. The path is the path alone: the
     * query string is never part of what is signed.
     */
    private fun signHeaders(method: String, pathWithQuery: String, body: ByteArray): Map<String, String> {
        val id = sessionId ?: throw SonoraNeedsVerification(null)
        val secret = sessionSecret ?: throw SonoraNeedsVerification(null)
        val ts = SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", Locale.US).apply {
            timeZone = TimeZone.getTimeZone("UTC")
        }.format(Date())
        val nonce = ByteArray(12).also { SecureRandom().nextBytes(it) }
            .joinToString("") { "%02x".format(it) }
        val bodyHash = MessageDigest.getInstance("SHA-256").digest(body)
            .joinToString("") { "%02x".format(it) }
        val window = System.currentTimeMillis() / 1000L / WINDOW_SECONDS
        val rollingKey = hmacSha256(
            secret.toByteArray(Charsets.UTF_8),
            "$window:$id".toByteArray(Charsets.UTF_8),
        )
        val rollingKeyB64 = java.util.Base64.getUrlEncoder().withoutPadding()
            .encodeToString(rollingKey)
        val path = pathWithQuery.substringBefore('?')
        val signingInput = "$SCHEME_LABEL\n${method.uppercase(Locale.US)}\n$path\n\n$bodyHash\n$ts\n$nonce\n$id\n$APP_VERSION\n$PLATFORM"
        val signature = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(
            hmacSha256(rollingKeyB64.toByteArray(Charsets.UTF_8), signingInput.toByteArray(Charsets.UTF_8)),
        )
        return mapOf(
            "${HEADER_PREFIX}Session" to id,
            "${HEADER_PREFIX}Timestamp" to ts,
            "${HEADER_PREFIX}Nonce" to nonce,
            "${HEADER_PREFIX}Body-Sha256" to bodyHash,
            "${HEADER_PREFIX}Signature" to signature,
            "${HEADER_PREFIX}App-Version" to APP_VERSION,
            "${HEADER_PREFIX}Platform" to PLATFORM,
        )
    }

    private fun hmacSha256(key: ByteArray, message: ByteArray): ByteArray {
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(SecretKeySpec(key, "HmacSHA256"))
        return mac.doFinal(message)
    }
}

/**
 * The `mornye://session-grant` redirect the Sonora verify page makes once the
 * check is done.
 *
 * The callback scheme is the gateway's, not this app's — the bootstrap answer
 * builds it — so this is answered the same way the other deep links are: the
 * activity reads the intent, this holds the grant, and the exchange runs from
 * there. The grant is single-use and bound to the challenge server-side, and
 * the `state` in the URL is the gateway's own nonce rather than anything this
 * app issued, so there is nothing local to check it against.
 */
object SonoraGrantLink {

    private const val EXTRA_CONSUMED = "zenith.sonoraGrantConsumed"

    /** The grant the redirect carried, or null when this intent is not one. */
    fun consume(intent: Intent?): String? {
        if (intent == null || intent.getBooleanExtra(EXTRA_CONSUMED, false)) return null
        val uri = intent.data ?: return null
        if (uri.scheme != "mornye" || uri.host != "session-grant") return null
        val grant = uri.getQueryParameter("grant")?.takeIf { it.isNotBlank() } ?: return null
        intent.putExtra(EXTRA_CONSUMED, true)
        return grant
    }
}
