# 🌊 Module 08: Reactive Financial Streams

> **Master real-time financial data processing with reactive streams and event-driven architectures**

## 🎯 **Learning Objectives**

By the end of this module, you will:
- ✅ Build real-time transaction processing streams
- ✅ Implement event-driven financial architectures
- ✅ Handle high-volume financial data with backpressure control
- ✅ Create financial analytics and reporting streams
- ✅ Design resilient streaming systems for Brazilian financial markets

---

## 📚 **Module Content**

### **Lesson 8.1: Real-time Transaction Streams (90 min)**
*Processing financial transactions in real-time with reactive streams*

#### **Transaction Event Streaming Architecture**
```java
@ApplicationScoped
public class TransactionStreamProcessor {
    
    @Incoming("raw-transactions")
    @Outgoing("processed-transactions")
    public Multi<ProcessedTransaction> processTransactionStream(Multi<RawTransaction> transactions) {
        return transactions
            .onItem().transformToUniAndMerge(this::enrichTransaction, 10)
            .onItem().transformToUniAndMerge(this::validateTransaction, 5)
            .onItem().transformToUniAndMerge(this::applyBusinessRules, 3)
            .onFailure().recoverWithItem(this::handleProcessingError)
            .onOverflow().buffer(1000)
            .onOverflow().drop();
    }
    
    private Uni<EnrichedTransaction> enrichTransaction(RawTransaction raw) {
        return Uni.combine().all().unis(
            accountService.getAccount(raw.getSourceAccountId()),
            accountService.getAccount(raw.getDestinationAccountId()),
            exchangeRateService.getCurrentRate(raw.getCurrency()),
            geolocationService.getLocation(raw.getSourceIP())
        ).asTuple()
        .map(tuple -> EnrichedTransaction.builder()
            .from(raw)
            .sourceAccount(tuple.getItem1())
            .destinationAccount(tuple.getItem2())
            .exchangeRate(tuple.getItem3())
            .geolocation(tuple.getItem4())
            .build()
        );
    }
    
    private Uni<ValidatedTransaction> validateTransaction(EnrichedTransaction enriched) {
        return Multi.createFrom().iterable(validationRules)
            .onItem().transformToUniAndMerge(rule -> rule.validate(enriched))
            .collect().asList()
            .map(results -> {
                ValidationResult combined = ValidationResult.combine(results);
                if (!combined.isValid()) {
                    throw new ValidationException(combined.getErrors());
                }
                return new ValidatedTransaction(enriched, combined);
            });
    }
}
```

#### **High-Frequency Transaction Processing**
```java
@ApplicationScoped
public class HighFrequencyTransactionProcessor {
    
    public Multi<TransactionResult> processHighVolumeStream(Multi<Transaction> transactions) {
        return transactions
            // Partition by account to maintain ordering per account
            .group().by(Transaction::getSourceAccountId)
            .onItem().transformToMultiAndMerge(accountGroup -> 
                processAccountTransactions(accountGroup)
            )
            // Merge results from all account partitions
            .merge();
    }
    
    private Multi<TransactionResult> processAccountTransactions(GroupedMulti<String, Transaction> accountTransactions) {
        return accountTransactions
            // Process transactions for this account sequentially to maintain consistency
            .onItem().transformToUniAndConcatenate(transaction -> 
                processTransaction(transaction)
                    .onFailure().recoverWithItem(ex -> 
                        TransactionResult.failed(transaction.getId(), ex.getMessage())
                    )
            )
            // Add backpressure control per account
            .onOverflow().buffer(100)
            .onOverflow().drop();
    }
    
    private Uni<TransactionResult> processTransaction(Transaction transaction) {
        return balanceService.updateBalance(
                transaction.getSourceAccountId(),
                transaction.getAmount().negate(),
                transaction.getId()
            )
            .flatMap(sourceUpdate -> 
                balanceService.updateBalance(
                    transaction.getDestinationAccountId(),
                    transaction.getAmount(),
                    transaction.getId()
                )
            )
            .map(destinationUpdate -> TransactionResult.success(transaction.getId()));
    }
}
```

#### **PIX Real-time Processing Stream**
```java
@ApplicationScoped
public class PIXStreamProcessor {
    
    @Incoming("pix-requests")
    @Outgoing("pix-responses")
    public Multi<PIXResponse> processPIXStream(Multi<PIXRequest> requests) {
        return requests
            // PIX must be processed within 10 seconds
            .onItem().transformToUniAndMerge(request -> 
                processPIXRequest(request)
                    .ifNoItem().after(Duration.ofSeconds(10))
                    .recoverWithItem(() -> PIXResponse.timeout(request.getEndToEndId())),
                20 // Max 20 concurrent PIX processing
            )
            .onFailure().invoke(ex -> bacenReporter.reportPIXFailure(ex))
            .onFailure().recoverWithItem(ex -> PIXResponse.systemError("PIX processing failed"));
    }
    
    private Uni<PIXResponse> processPIXRequest(PIXRequest request) {
        return validatePIXKey(request.getDestinationKey())
            .flatMap(key -> executeInstantTransfer(request, key))
            .flatMap(transfer -> notifyPIXParticipants(transfer))
            .map(notification -> PIXResponse.success(request.getEndToEndId()));
    }
    
    // Real-time PIX notification streaming
    @Outgoing("pix-notifications")
    public Multi<PIXNotification> streamPIXNotifications() {
        return Multi.createFrom().publisher(
            pixNotificationPublisher.getNotificationStream()
        )
        .onItem().transform(this::enrichPIXNotification)
        .onFailure().retry().indefinitely()
        .broadcast().toAllSubscribers();
    }
}
```

---

### **Lesson 8.2: Event-Driven Financial Architecture (90 min)**
*Building scalable event-driven systems for financial operations*

#### **Financial Event Sourcing Streams**
```java
@ApplicationScoped
public class FinancialEventStore {
    
    @Incoming("domain-events")
    public Uni<Void> persistEvents(Multi<DomainEvent> events) {
        return events
            .group().intoLists().of(100, Duration.ofSeconds(1)) // Batch events
            .onItem().transformToUniAndMerge(batch -> 
                persistEventBatch(batch)
                    .onFailure().retry().atMost(3)
            )
            .collect().asList()
            .replaceWithVoid();
    }
    
    @Outgoing("account-events")
    public Multi<AccountEvent> streamAccountEvents() {
        return Multi.createFrom().publisher(
            eventStore.getEventStream("account-events")
        )
        .onItem().castTo(AccountEvent.class)
        .onFailure().retry().indefinitely();
    }
    
    @Outgoing("transaction-events")
    public Multi<TransactionEvent> streamTransactionEvents() {
        return Multi.createFrom().publisher(
            eventStore.getEventStream("transaction-events")
        )
        .onItem().castTo(TransactionEvent.class)
        .onFailure().retry().indefinitely();
    }
}
```

#### **Event-Driven Account Management**
```java
@ApplicationScoped
public class EventDrivenAccountService {
    
    @Incoming("account-commands")
    @Outgoing("account-events")
    public Multi<AccountEvent> processAccountCommands(Multi<AccountCommand> commands) {
        return commands
            .onItem().transformToUniAndMerge(command -> 
                processCommand(command)
                    .onFailure().recoverWithItem(ex -> 
                        AccountEvent.commandFailed(command.getAccountId(), ex.getMessage())
                    )
            );
    }
    
    private Uni<AccountEvent> processCommand(AccountCommand command) {
        return switch (command.getType()) {
            case CREATE_ACCOUNT -> processCreateAccount((CreateAccountCommand) command);
            case UPDATE_BALANCE -> processUpdateBalance((UpdateBalanceCommand) command);
            case FREEZE_ACCOUNT -> processFreezeAccount((FreezeAccountCommand) command);
            case CLOSE_ACCOUNT -> processCloseAccount((CloseAccountCommand) command);
        };
    }
    
    private Uni<AccountEvent> processUpdateBalance(UpdateBalanceCommand command) {
        return accountRepository.findById(command.getAccountId())
            .flatMap(account -> {
                // Apply business rules
                if (command.getAmount().compareTo(BigDecimal.ZERO) < 0 && 
                    account.getBalance().add(command.getAmount()).compareTo(BigDecimal.ZERO) < 0) {
                    return Uni.createFrom().item(
                        AccountEvent.balanceUpdateRejected(account.getId(), "Insufficient funds")
                    );
                }
                
                // Update balance
                account.setBalance(account.getBalance().add(command.getAmount()));
                return accountRepository.save(account)
                    .map(savedAccount -> AccountEvent.balanceUpdated(
                        savedAccount.getId(), 
                        command.getAmount(), 
                        savedAccount.getBalance()
                    ));
            });
    }
}
```

#### **Financial Event Projections**
```java
@ApplicationScoped
public class FinancialProjectionService {
    
    @Incoming("account-events")
    public Uni<Void> updateAccountProjections(Multi<AccountEvent> events) {
        return events
            .onItem().transformToUniAndMerge(event -> 
                updateAccountBalance(event)
                    .onFailure().invoke(ex -> 
                        log.error("Failed to update account projection for event: {}", event, ex)
                    )
                    .onFailure().recoverWithItem(() -> null)
            )
            .collect().asList()
            .replaceWithVoid();
    }
    
    @Incoming("transaction-events")
    public Uni<Void> updateTransactionProjections(Multi<TransactionEvent> events) {
        return events
            .group().by(TransactionEvent::getAccountId)
            .onItem().transformToUniAndMerge(accountEvents -> 
                updateAccountTransactionHistory(accountEvents)
            )
            .collect().asList()
            .replaceWithVoid();
    }
    
    private Uni<Void> updateAccountBalance(AccountEvent event) {
        return switch (event.getType()) {
            case BALANCE_UPDATED -> balanceProjectionRepository.updateBalance(
                event.getAccountId(), 
                event.getNewBalance()
            );
            case ACCOUNT_FROZEN -> balanceProjectionRepository.markFrozen(
                event.getAccountId()
            );
            case ACCOUNT_CLOSED -> balanceProjectionRepository.markClosed(
                event.getAccountId()
            );
            default -> Uni.createFrom().voidItem();
        };
    }
}
```

---

### **Lesson 8.3: Financial Analytics and Reporting Streams (90 min)**
*Real-time financial analytics and regulatory reporting with reactive streams*

#### **Real-time Financial Metrics**
```java
@ApplicationScoped
public class FinancialMetricsProcessor {
    
    @Incoming("transaction-events")
    @Outgoing("financial-metrics")
    public Multi<FinancialMetric> calculateRealTimeMetrics(Multi<TransactionEvent> transactions) {
        return transactions
            .group().intoLists().of(100, Duration.ofSeconds(5)) // 5-second windows
            .onItem().transform(this::calculateMetricsForBatch)
            .onItem().disjoint(); // Flatten metrics
    }
    
    private List<FinancialMetric> calculateMetricsForBatch(List<TransactionEvent> batch) {
        List<FinancialMetric> metrics = new ArrayList<>();
        
        // Transaction volume metrics
        metrics.add(FinancialMetric.transactionVolume(
            batch.size(),
            Instant.now()
        ));
        
        // Transaction value metrics
        BigDecimal totalValue = batch.stream()
            .map(TransactionEvent::getAmount)
            .reduce(BigDecimal.ZERO, BigDecimal::add);
        
        metrics.add(FinancialMetric.transactionValue(
            totalValue,
            Instant.now()
        ));
        
        // Average transaction size
        BigDecimal averageSize = totalValue.divide(
            BigDecimal.valueOf(batch.size()),
            2,
            RoundingMode.HALF_UP
        );
        
        metrics.add(FinancialMetric.averageTransactionSize(
            averageSize,
            Instant.now()
        ));
        
        // Currency distribution
        Map<Currency, Long> currencyDistribution = batch.stream()
            .collect(Collectors.groupingBy(
                TransactionEvent::getCurrency,
                Collectors.counting()
            ));
        
        currencyDistribution.forEach((currency, count) -> 
            metrics.add(FinancialMetric.currencyDistribution(
                currency,
                count,
                Instant.now()
            ))
        );
        
        return metrics;
    }
    
    // Fraud detection metrics
    @Incoming("fraud-events")
    @Outgoing("fraud-metrics")
    public Multi<FraudMetric> calculateFraudMetrics(Multi<FraudEvent> fraudEvents) {
        return fraudEvents
            .group().intoLists().of(50, Duration.ofMinutes(1))
            .onItem().transform(batch -> FraudMetric.builder()
                .fraudAttempts(batch.size())
                .fraudTypes(extractFraudTypes(batch))
                .affectedAccounts(extractAffectedAccounts(batch))
                .timestamp(Instant.now())
                .build()
            );
    }
}
```

#### **Regulatory Reporting Streams**
```java
@ApplicationScoped
public class RegulatoryReportingProcessor {
    
    @Incoming("transaction-events")
    public Multi<BACENReport> generateBACENReports(Multi<TransactionEvent> transactions) {
        return transactions
            .select().where(this::requiresBACENReporting)
            .group().intoLists().of(1000, Duration.ofHours(1)) // Hourly batches
            .onItem().transformToUniAndMerge(batch -> 
                generateBACENReport(batch)
                    .onFailure().retry().atMost(3)
            );
    }
    
    private boolean requiresBACENReporting(TransactionEvent event) {
        // BACEN requires reporting for transactions > R$ 10,000
        return event.getAmount().compareTo(BACEN_REPORTING_THRESHOLD) > 0 ||
               event.isInternational() ||
               event.isCashTransaction();
    }
    
    private Uni<BACENReport> generateBACENReport(List<TransactionEvent> transactions) {
        return Uni.createFrom().item(() -> {
            BACENReport report = BACENReport.builder()
                .reportId(UUID.randomUUID().toString())
                .reportingPeriod(getCurrentReportingPeriod())
                .institutionCode(INSTITUTION_CODE)
                .transactions(transactions.stream()
                    .map(this::toBACENTransaction)
                    .collect(Collectors.toList()))
                .build();
                
            return report;
        })
        .flatMap(report -> 
            bacenSubmissionService.submitReport(report)
                .map(submission -> report.withSubmissionId(submission.getId()))
        );
    }
    
    // LGPD compliance reporting
    @Incoming("data-access-events")
    public Multi<LGPDReport> generateLGPDReports(Multi<DataAccessEvent> accessEvents) {
        return accessEvents
            .group().by(DataAccessEvent::getUserId)
            .onItem().transformToMultiAndMerge(userEvents -> 
                userEvents
                    .group().intoLists().of(Duration.ofDays(1)) // Daily user activity
                    .onItem().transform(dailyEvents -> 
                        LGPDReport.userDataAccess(
                            userEvents.key(),
                            dailyEvents,
                            LocalDate.now()
                        )
                    )
            );
    }
}
```

#### **Risk Monitoring Streams**
```java
@ApplicationScoped
public class RiskMonitoringProcessor {
    
    @Incoming("transaction-events")
    @Outgoing("risk-alerts")
    public Multi<RiskAlert> monitorTransactionRisk(Multi<TransactionEvent> transactions) {
        return transactions
            .onItem().transformToUniAndMerge(transaction -> 
                assessTransactionRisk(transaction)
                    .map(riskScore -> {
                        if (riskScore.isHigh()) {
                            return RiskAlert.highRisk(transaction, riskScore);
                        } else if (riskScore.isMedium()) {
                            return RiskAlert.mediumRisk(transaction, riskScore);
                        }
                        return null; // No alert for low risk
                    })
            )
            .select().where(Objects::nonNull);
    }
    
    private Uni<RiskScore> assessTransactionRisk(TransactionEvent transaction) {
        return Uni.combine().all().unis(
            velocityRiskService.assessVelocity(transaction),
            amountRiskService.assessAmount(transaction),
            geolocationRiskService.assessLocation(transaction),
            behaviorRiskService.assessBehavior(transaction)
        ).asTuple()
        .map(tuple -> RiskScore.combine(
            tuple.getItem1(),
            tuple.getItem2(),
            tuple.getItem3(),
            tuple.getItem4()
        ));
    }
    
    // Account behavior analysis
    @Incoming("account-events")
    public Multi<BehaviorAlert> analyzeBehaviorPatterns(Multi<AccountEvent> events) {
        return events
            .group().by(AccountEvent::getAccountId)
            .onItem().transformToMultiAndMerge(accountEvents -> 
                accountEvents
                    .group().intoLists().of(Duration.ofHours(24)) // Daily behavior analysis
                    .onItem().transformToUniAndMerge(dailyEvents -> 
                        behaviorAnalysisService.analyzeDailyBehavior(
                            accountEvents.key(),
                            dailyEvents
                        )
                    )
                    .select().where(analysis -> analysis.hasAnomalies())
                    .map(analysis -> BehaviorAlert.anomalyDetected(
                        accountEvents.key(),
                        analysis.getAnomalies()
                    ))
            );
    }
}
```

---

### **Lesson 8.4: Backpressure and Flow Control (90 min)**
*Managing high-volume financial data streams with proper flow control*

#### **Backpressure Strategies for Financial Streams**
```java
@ApplicationScoped
public class BackpressureController {
    
    public Multi<ProcessedTransaction> processWithBackpressure(Multi<RawTransaction> transactions) {
        return transactions
            // Strategy 1: Buffer with overflow handling
            .onOverflow().buffer(5000)
            .onOverflow().drop(item -> {
                log.warn("Dropping transaction due to overflow: {}", item.getId());
                alertService.notifyOverflow("transaction-processing");
            })
            
            // Strategy 2: Rate limiting
            .onItem().transformToUniAndMerge(
                transaction -> processTransaction(transaction),
                50 // Max 50 concurrent processing
            )
            
            // Strategy 3: Adaptive processing based on system load
            .onItem().transformToUniAndMerge(
                transaction -> {
                    int concurrency = calculateOptimalConcurrency();
                    return processTransaction(transaction);
                },
                this::calculateOptimalConcurrency
            );
    }
    
    private int calculateOptimalConcurrency() {
        double cpuUsage = systemMetrics.getCpuUsage();
        double memoryUsage = systemMetrics.getMemoryUsage();
        int queueSize = systemMetrics.getProcessingQueueSize();
        
        // Adaptive concurrency based on system resources
        if (cpuUsage > 0.8 || memoryUsage > 0.8) {
            return Math.max(5, getCurrentConcurrency() - 5);
        } else if (cpuUsage < 0.5 && memoryUsage < 0.5 && queueSize < 100) {
            return Math.min(100, getCurrentConcurrency() + 5);
        }
        
        return getCurrentConcurrency();
    }
    
    // PIX-specific backpressure (must maintain 10-second SLA)
    public Multi<PIXResult> processPIXWithBackpressure(Multi<PIXRequest> requests) {
        return requests
            // PIX cannot be dropped, so use different strategies
            .onOverflow().buffer(1000)
            .onOverflow().invoke(() -> {
                // Scale up processing capacity
                scaleUpPIXProcessing();
                alertService.notifyPIXOverload();
            })
            
            // Process with guaranteed SLA
            .onItem().transformToUniAndMerge(request -> 
                processPIXRequest(request)
                    .ifNoItem().after(Duration.ofSeconds(8)) // 2-second buffer
                    .recoverWithItem(() -> {
                        // Emergency processing path
                        return emergencyPIXProcessor.process(request);
                    }),
                20 // Max concurrent PIX processing
            );
    }
}
```

#### **Load Balancing and Partitioning**
```java
@ApplicationScoped
public class StreamPartitioningService {
    
    public Multi<TransactionResult> processWithPartitioning(Multi<Transaction> transactions) {
        return transactions
            // Partition by account to maintain ordering
            .group().by(transaction -> 
                Math.abs(transaction.getSourceAccountId().hashCode()) % PARTITION_COUNT
            )
            .onItem().transformToMultiAndMerge(partition -> 
                processPartition(partition)
            );
    }
    
    private Multi<TransactionResult> processPartition(GroupedMulti<Integer, Transaction> partition) {
        return partition
            // Sequential processing within partition to maintain consistency
            .onItem().transformToUniAndConcatenate(transaction -> 
                processTransaction(transaction)
                    .onFailure().recoverWithItem(ex -> 
                        TransactionResult.failed(transaction.getId(), ex.getMessage())
                    )
            )
            // Partition-level backpressure
            .onOverflow().buffer(500)
            .onOverflow().drop();
    }
    
    // Geographic partitioning for international transactions
    public Multi<InternationalTransferResult> processInternationalTransfers(
            Multi<InternationalTransfer> transfers) {
        
        return transfers
            .group().by(transfer -> transfer.getDestinationCountry())
            .onItem().transformToMultiAndMerge(countryGroup -> 
                processCountryTransfers(countryGroup)
            );
    }
    
    private Multi<InternationalTransferResult> processCountryTransfers(
            GroupedMulti<String, InternationalTransfer> countryTransfers) {
        
        String country = countryTransfers.key();
        CountryProcessingConfig config = getCountryConfig(country);
        
        return countryTransfers
            .onItem().transformToUniAndMerge(
                transfer -> processInternationalTransfer(transfer, config),
                config.getMaxConcurrency()
            )
            .onOverflow().buffer(config.getBufferSize())
            .onOverflow().invoke(() -> 
                alertService.notifyCountryOverload(country)
            );
    }
}
```

#### **Circuit Breaker for Streams**
```java
@ApplicationScoped
public class StreamCircuitBreaker {
    
    private final Map<String, CircuitBreakerState> circuitStates = new ConcurrentHashMap<>();
    
    public <T, R> Multi<R> processWithCircuitBreaker(
            String serviceName,
            Multi<T> stream,
            Function<T, Uni<R>> processor,
            Function<T, Uni<R>> fallback) {
        
        CircuitBreakerState state = circuitStates.computeIfAbsent(
            serviceName, 
            k -> new CircuitBreakerState()
        );
        
        return stream
            .onItem().transformToUniAndMerge(item -> {
                if (state.isOpen()) {
                    if (state.shouldAttemptReset()) {
                        state.setHalfOpen();
                        return processor.apply(item)
                            .invoke(result -> state.recordSuccess())
                            .onFailure().invoke(ex -> {
                                state.recordFailure();
                                state.setOpen();
                            })
                            .onFailure().recoverWithUni(ex -> fallback.apply(item));
                    } else {
                        return fallback.apply(item);
                    }
                }
                
                return processor.apply(item)
                    .invoke(result -> state.recordSuccess())
                    .onFailure().invoke(ex -> {
                        state.recordFailure();
                        if (state.shouldOpen()) {
                            state.setOpen();
                            alertService.notifyCircuitBreakerOpen(serviceName);
                        }
                    })
                    .onFailure().recoverWithUni(ex -> fallback.apply(item));
            });
    }
    
    // Example usage for external service integration
    public Multi<ExchangeRateResult> getExchangeRatesWithCircuitBreaker(
            Multi<ExchangeRateRequest> requests) {
        
        return processWithCircuitBreaker(
            "exchange-rate-service",
            requests,
            request -> externalExchangeService.getRate(request),
            request -> cachedExchangeService.getRate(request)
        );
    }
}
```

---

## 💻 **Hands-on Exercises**

### **Exercise 8.1: Real-time Transaction Processing**
**Duration**: 4 hours | **Difficulty**: ⭐⭐⭐⭐☆

Build a real-time transaction processing system:
- High-volume transaction stream processing
- Real-time validation and enrichment
- Backpressure handling and flow control
- Performance monitoring and alerting

### **Exercise 8.2: Event-Driven Financial Architecture**
**Duration**: 5 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Implement a complete event-driven financial system:
- Event sourcing with financial events
- Command and query separation
- Event projections and read models
- Saga patterns for distributed transactions

### **Exercise 8.3: Financial Analytics and Reporting**
**Duration**: 6 hours | **Difficulty**: ⭐⭐⭐⭐⭐

Create a comprehensive analytics and reporting system:
- Real-time financial metrics calculation
- Regulatory reporting automation
- Risk monitoring and alerting
- Performance optimization and scaling

---

## 🇧🇷 **Brazilian Financial Streaming Systems**

### **PIX Real-time Processing**
```java
@ApplicationScoped
public class PIXRealTimeProcessor {
    
    @Incoming("pix-requests")
    @Outgoing("pix-responses")
    public Multi<PIXResponse> processPIXRealTime(Multi<PIXRequest> requests) {
        return requests
            .onItem().transformToUniAndMerge(request -> 
                processPIXInstantly(request)
                    .ifNoItem().after(Duration.ofSeconds(10))
                    .recoverWithItem(() -> PIXResponse.timeout(request)),
                50 // High concurrency for PIX
            )
            .onFailure().invoke(ex -> bacenReporter.reportPIXSystemFailure(ex));
    }
}
```

### **BACEN Regulatory Streaming**
```java
@ApplicationScoped
public class BACENRegulatoryStreaming {
    
    @Incoming("financial-events")
    @Outgoing("bacen-reports")
    public Multi<BACENReport> streamRegulatoryReports(Multi<FinancialEvent> events) {
        return events
            .select().where(this::requiresBACENReporting)
            .group().intoLists().of(Duration.ofHours(1))
            .onItem().transformToUniAndMerge(batch -> 
                generateBACENReport(batch)
                    .onFailure().retry().atMost(3)
            );
    }
}
```

---

## 📊 **Assessment**

### **Streaming Architecture Quiz (45 min)**
- Reactive streams concepts
- Backpressure strategies
- Event-driven patterns
- Performance optimization

### **Capstone Streaming Project (5 hours)**
- Build complete streaming financial system
- Handle high-volume real-time data
- Implement comprehensive monitoring
- Demonstrate production scalability

### **Passing Criteria**
- **90%** minimum score on architecture quiz
- **Production-grade streaming system** with all requirements
- **Performance benchmarks** meeting financial industry standards
- **Comprehensive monitoring** and alerting implementation

---

## 📚 **Additional Resources**

### **Required Reading**
- "Streaming Systems" - Tyler Akidau
- "Kafka: The Definitive Guide" - Neha Narkhede
- "Reactive Streams Specification"

### **Brazilian Context**
- PIX Real-time Processing Requirements
- BACEN Streaming Data Guidelines
- Open Banking Event Streaming Standards

### **Performance and Scaling**
- Reactive streams performance tuning
- Kafka optimization for financial systems
- Monitoring streaming applications

---

**Ready to master reactive financial streams?** 🚀

[Continue to Module 09: Production Financial Systems →](../09-production-systems/)
