package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.github.resilience4j.retry.Retry
import io.github.resilience4j.retry.RetryConfig
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.future.await
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.payments.repository.PaymentRepository
import java.net.SocketTimeoutException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.TimeUnit
import kotlin.math.ceil
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.nanoseconds


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    override val properties: PaymentAccountProperties,
    private val paymentRepository: PaymentRepository,
    private val paymentProviderHostPort: String,
    private val token: String,
    meterRegistry: MeterRegistry,
) : PaymentExternalSystemAdapter {

    private companion object {
        const val MAX_ATTEMPTS = 4
        const val TIMEOUT_PERCENTILE = 0.8
        const val TIMEOUT_MARGIN = 1.2
        const val NORMAL_PROCESSING_TIME_FACTOR = 2.0

        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    private val client = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_2)
        .build()
    private val rateWindow = Duration.ofMillis(1020)
    private val rateLimiter = SlidingWindowRateLimiter(rateLimitPerSec.toLong(), rateWindow)
    private val semaphore = Semaphore(parallelRequests)
    private val firstAttemptQueue = Mutex()
    private var waitingRetries = 0

    private val paymentRetry = Retry.of(
        "payment-$accountName",
        RetryConfig.custom<Boolean>()
            .maxAttempts(MAX_ATTEMPTS)
            .waitDuration(Duration.ZERO)
            .retryOnResult { retryRequired -> retryRequired && !Thread.currentThread().isInterrupted }
            .retryOnException { false }
            .build()
    )

    private val paymentRetries = meterRegistry.counter(
        "payment.external.retries",
        "service", serviceName,
        "accountName", accountName,
    )

    private val paymentRequestDuration = Timer.builder("payment.external.duration")
        .tag("service", serviceName)
        .tag("accountName", accountName)
        .publishPercentiles(0.5, TIMEOUT_PERCENTILE, 0.9, 0.95, 0.99)
        .register(meterRegistry)

    override suspend fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        var attempt = 0
        val retry = paymentRetry.context<Boolean>()
        do {
            val retryRequired = performPaymentAttempt(paymentId, amount, paymentStartedAt, deadline, ++attempt)
        } while (retry.onResult(retryRequired))
        retry.onComplete()
    }

    private suspend fun performPaymentAttempt(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        attempt: Int,
    ): Boolean {
        if (now() >= deadline || Thread.currentThread().isInterrupted) return false

        val transactionId = UUID.randomUUID()

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        paymentRepository.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }

        logger.debug("[{}] Submit: {}, txId: {}", accountName, paymentId, transactionId)

        try {
            semaphore.acquire()
            try {
                if (attempt == 1) firstAttemptQueue.lock()
                else synchronized(rateLimiter) { waitingRetries++ }
                try {
                    while (true) {
                        val remainingMillis = deadline - now()
                        if (remainingMillis <= 0) throw SocketTimeoutException("Payment deadline exceeded")
                        val permitted = synchronized(rateLimiter) {
                            (attempt > 1 || waitingRetries == 0) && rateLimiter.tick()
                        }
                        if (permitted) break
                        delay(minOf(10L, remainingMillis))
                    }
                } finally {
                    if (attempt == 1) firstAttemptQueue.unlock()
                    else synchronized(rateLimiter) { waitingRetries-- }
                }

                val timeout = requestTimeout()
                val request = HttpRequest.newBuilder()
                    .uri(URI("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$timeout"))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build()

                val remainingMillis = deadline - now()
                if (remainingMillis <= 0) throw SocketTimeoutException("Payment deadline exceeded")
                val clientTimeout = minOf((timeout.toNanos() * TIMEOUT_MARGIN).nanoseconds, remainingMillis.milliseconds)
                if (attempt > 1) paymentRetries.increment()
                val requestStartedAt = System.nanoTime()
                val response = try {
                    withTimeoutOrNull(clientTimeout) {
                        client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).await()
                    } ?: throw HttpTimeoutException("Payment request timed out")
                } finally {
                    paymentRequestDuration.record(System.nanoTime() - requestStartedAt, TimeUnit.NANOSECONDS)
                }
                val responseCode = response.statusCode()
                val responseBody = response.body()

                val body = try {
                    mapper.readValue(responseBody, ExternalSysResponse::class.java)
                } catch (e: Exception) {
                    logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: $responseCode, reason: $responseBody")
                    ExternalSysResponse(transactionId.toString(), paymentId.toString(),false, e.message)
                }

                val rateLimited = responseCode == 429

                // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
                // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
                paymentRepository.update(paymentId) {
                    it.logProcessing(body.result, now(), transactionId, reason = body.message)
                }

                if (body.result) return false
                logger.warn("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId, attempt: $attempt, message: ${body.message}")

                if (responseCode == 408) return true
                if (!rateLimited) return responseCode in 200..299 && body.message == "Temporary error"
            } finally {
                semaphore.release()
            }
        } catch (e: CancellationException) {
            paymentRepository.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = "Payment cancelled.")
            }
            throw e
        } catch (e: Exception) {
            val requestTimedOut = e is HttpTimeoutException
            when {
                requestTimedOut || e is SocketTimeoutException -> {
                    logger.error("[$accountName] Payment timeout for txId: $transactionId, payment: $paymentId", e)
                    paymentRepository.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = "Request timeout.")
                    }
                }
                else -> {
                    logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)

                    paymentRepository.update(paymentId) {
                        it.logProcessing(false, now(), transactionId, reason = e.message)
                    }
                }
            }
            if (e is InterruptedException) Thread.currentThread().interrupt()
            return requestTimedOut
        }

        if (attempt >= MAX_ATTEMPTS) return false
        val retryDelayMillis = rateWindow.toMillis()
        if (deadline - now() <= retryDelayMillis + requestAverageProcessingTime.toMillis()) return false

        delay(retryDelayMillis)
        return true
    }

    private fun requestTimeout(): Duration {
        val averageNanos = requestAverageProcessingTime.toNanos().toDouble()
        val percentile = paymentRequestDuration.takeSnapshot().percentileValues()
            .firstOrNull { it.percentile() == TIMEOUT_PERCENTILE }
            ?.value(TimeUnit.NANOSECONDS)
            ?.takeIf { it.isFinite() && it > 0 } ?: averageNanos
        val normalProcessingNanos = averageNanos * NORMAL_PROCESSING_TIME_FACTOR
        return Duration.ofNanos(ceil(maxOf(percentile, normalProcessingNanos) * TIMEOUT_MARGIN).toLong().coerceAtLeast(1))
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
