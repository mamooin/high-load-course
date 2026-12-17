package ru.quipy.payments.repository

import com.zaxxer.hikari.HikariDataSource
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import org.springframework.stereotype.Service
import ru.quipy.core.EventSourcingService
import ru.quipy.domain.Event
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.PaymentAggregateState
import ru.quipy.payments.logic.create
import java.util.UUID

@Service
class PaymentRepository(
    dataSource: HikariDataSource,
    private val payments: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
) {
    @OptIn(ExperimentalCoroutinesApi::class)
    private val dispatcher = Dispatchers.IO.limitedParallelism(dataSource.maximumPoolSize)

    suspend fun create(paymentId: UUID, orderId: UUID, amount: Int) = withContext(dispatcher) {
        payments.create { it.create(paymentId, orderId, amount) }
    }

    suspend fun update(paymentId: UUID, change: (PaymentAggregateState) -> Event<PaymentAggregate>) {
        withContext(NonCancellable) {
            withContext(dispatcher) {
                payments.update(paymentId, command = change)
            }
        }
    }
}
