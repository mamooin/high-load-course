package ru.quipy.payments.logic

import io.github.resilience4j.ratelimiter.RateLimiter
import io.github.resilience4j.ratelimiter.RateLimiterConfig
import io.micrometer.core.instrument.FunctionCounter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.core.env.Environment
import org.springframework.stereotype.Service
import ru.quipy.payments.repository.PaymentRepository
import java.time.Duration
import java.util.*
import java.util.concurrent.atomic.AtomicLong
import kotlin.math.ceil
import kotlin.time.Duration.Companion.nanoseconds

@Service
class OrderPayer(
    paymentAccounts: List<PaymentExternalSystemAdapter>,
    meterRegistry: MeterRegistry,
    environment: Environment,
) {

    companion object {
        private const val DEADLINE_USAGE_RATIO = 0.75
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentRepository: PaymentRepository

    @Autowired
    private lateinit var paymentService: PaymentService

    private val parallelRequests = paymentAccounts.minOf { it.properties.parallelRequests }
    private val averageProcessingTimeSeconds = paymentAccounts.sumOf {
        it.properties.averageProcessingTime.toMillis() / 1000.0
    }

    private val processingTimeReserveSeconds = 2.0

    private val processingRate = minOf(
        paymentAccounts.minOf { it.properties.rateLimitPerSec }.toDouble(),
        parallelRequests / averageProcessingTimeSeconds,
    )

    @Volatile
    private var pendingPaymentsCount = 0

    private val maxConcurrentPayments = ceil(
        processingRate * maxOf(processingTimeReserveSeconds, averageProcessingTimeSeconds)
    ).toInt().coerceIn(1, parallelRequests)
    private val paymentSlots = Semaphore(maxConcurrentPayments)
    private val activePayments get() = maxConcurrentPayments - paymentSlots.availablePermits

    private val queueWaitSeconds = when {
        averageProcessingTimeSeconds <= processingTimeReserveSeconds -> 1.0
        maxConcurrentPayments == parallelRequests -> 1.0
        else -> averageProcessingTimeSeconds
    }
    private val queueCapacity = ceil(processingRate * queueWaitSeconds).toInt().coerceAtLeast(1)

    private val paymentRateLimiter = RateLimiter.of(
        "incoming-payments",
        RateLimiterConfig.custom()
            .limitForPeriod(paymentAccounts.minOf { it.properties.rateLimitPerSec })
            .limitRefreshPeriod(Duration.ofMillis(1020))
            .build()
    )

    private val paymentScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val completedPayments = AtomicLong()

    private val paymentQueueSize = Gauge.builder(
        "payment.queue.size",
        this) { (it.pendingPaymentsCount - it.activePayments).coerceAtLeast(0).toDouble() }
            .tag("service", environment.getRequiredProperty("payment.service-name"))
            .register(meterRegistry)

    private val paymentActive = Gauge.builder(
        "payment.active",
        this) { it.activePayments.toDouble() }
            .tag("service", environment.getRequiredProperty("payment.service-name"))
            .register(meterRegistry)

    private val paymentCompletedTasks = FunctionCounter.builder(
        "executor.completed",
        completedPayments) { it.get().toDouble() }
            .baseUnit("tasks")
            .tag("name", "payment-submission-executor")
            .tag("service", environment.getRequiredProperty("payment.service-name"))
            .register(meterRegistry)

    suspend fun awaitPaymentPermission(deadline: Long): Boolean {
        val remainingMillis = deadline - System.currentTimeMillis()
        if (remainingMillis < processingTimeReserveSeconds * 1000) return false

        val timeoutMillis = (remainingMillis - (processingTimeReserveSeconds + queueWaitSeconds) * 1000)
            .toLong().coerceAtLeast(0)
        val waitNanos = synchronized(paymentRateLimiter) {
            paymentRateLimiter.changeTimeoutDuration(Duration.ofMillis(timeoutMillis))
            paymentRateLimiter.reservePermission()
        }
        if (waitNanos < 0) return false

        delay(waitNanos.nanoseconds)
        return true
    }

    @Synchronized
    fun tryReservePayment(deadline: Long): Boolean {
        if (!paymentScope.isActive || pendingPaymentsCount >= maxConcurrentPayments + queueCapacity) return false

        val remainingSeconds = (deadline - System.currentTimeMillis()) / 1000.0
        val estimatedCompletionSeconds = maxOf(
            averageProcessingTimeSeconds,
            (pendingPaymentsCount + 1) / processingRate,
        )
        if (estimatedCompletionSeconds > remainingSeconds * DEADLINE_USAGE_RATIO) return false

        pendingPaymentsCount++
        return true
    }

    @Synchronized
    fun releasePayment() {
        pendingPaymentsCount--
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = System.currentTimeMillis()
        paymentScope.launch {
            try {
                paymentSlots.withPermit {
                    paymentRepository.create(paymentId, orderId, amount)
                    logger.trace("Payment $paymentId for order $orderId created.")

                    paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
                }
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                if (e is InterruptedException) Thread.currentThread().interrupt()
                logger.error("Payment task failed for payment $paymentId, order $orderId", e)
            }
        }.invokeOnCompletion {
            releasePayment()
            completedPayments.incrementAndGet()
        }
        return createdAt
    }

    @PreDestroy
    fun shutdown() {
        paymentScope.cancel()
    }
}